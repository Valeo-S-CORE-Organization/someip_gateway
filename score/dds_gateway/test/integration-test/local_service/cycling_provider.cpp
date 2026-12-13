/********************************************************************************
 * Copyright (c) 2026 Contributors to the Eclipse Foundation
 *
 * See the NOTICE file(s) distributed with this work for additional
 * information regarding copyright ownership.
 *
 * This program and the accompanying materials are made available under the
 * terms of the Apache License Version 2.0 which is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * SPDX-License-Identifier: Apache-2.0
 ********************************************************************************/
// Cycling provider for the integration tests: Abhishek's provider variant C1 ("automatic provider
// cycling") and the timing sweep C2. It offers one instance of the probe service, then toggles
// OfferService() / StopOfferService() every dwell interval for a fixed number of full cycles,
// finishes OFFERED, and keeps sending until SIGINT / SIGTERM.
//
//   cycling_<s1|s2>_<offered|unavailable>_<dwell>ms <path/to/mw_com_config.json>
//
// There are no options: every variant is its own program, with its settings fixed at build time
// (see BUILD, local_defines). The only argument is the mw::com configuration, as for every app.
//
//   CYCLING_SERVICE        1 = S1 = probe/Probe1 (200/1), 2 = S2 = probe/Probe2 (200/2)
//   CYCLING_START_OFFERED  1 = offered first (S1 in the guide), 0 = unavailable first (S2)
//   CYCLING_DWELL_MS       time in each state
//   CYCLING_CYCLES         full cycles (one offered + one unavailable period each)
//
// Rules from the guide, and how this program keeps them:
// - Keep the skeleton alive: it is created once; only OfferService() / StopOfferService() repeat.
// - Check API results: a failed OfferService() / Allocate() / Send() is logged and counted.
// - Send only while offered, and stop sending before StopOfferService(): one thread does both, so
//   no Send() can run during StopOfferService().
// - Log operation entry and exit, service and cycle: "[cycling] <instance> cycle c/N: ... begin/end".
//
// Every sample carries the number of the offer it was sent in (the "offer marker"), so a test can
// check that no sample of an old offer arrives after a newer offer:
//   DoorEvent:  door_id = offer marker (low 8 bits)
//   ProbeEvent: u32 = (offer marker << 16) | sequence number inside that offer (low 16 bits)

#include "score/dds_gateway/test/integration-test/local_service/probe_interface.h"

#include <score/mw/com/runtime.h>
#include <score/mw/com/types.h>
#include <score/mw/log/logging.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <string>
#include <string_view>
#include <thread>

#if !defined(CYCLING_SERVICE) || !defined(CYCLING_START_OFFERED) || !defined(CYCLING_DWELL_MS) || \
    !defined(CYCLING_CYCLES)
#error "build a variant from BUILD: CYCLING_SERVICE, CYCLING_START_OFFERED, CYCLING_DWELL_MS, CYCLING_CYCLES"
#endif

namespace
{

using dds_gateway::integration_test::AlignmentProbe;
using dds_gateway::integration_test::DoorStatus;
using ProbeSkeleton = score::mw::com::AsSkeleton<dds_gateway::integration_test::ProbeServiceInterface>;

constexpr std::string_view kInstance = (CYCLING_SERVICE == 1) ? "probe/Probe1" : "probe/Probe2";
constexpr bool kStartOffered = (CYCLING_START_OFFERED != 0);
constexpr std::chrono::milliseconds kDwell{CYCLING_DWELL_MS};
constexpr std::uint32_t kCycles = CYCLING_CYCLES;
static_assert((CYCLING_SERVICE == 1) || (CYCLING_SERVICE == 2), "S1 or S2");
static_assert(CYCLING_DWELL_MS >= 10, "shorter dwells are below gatewayd's 10 ms link poll");

/// Five samples per offered period, at most one every 100 ms (the guide suggests 100-500 ms).
constexpr std::chrono::milliseconds kSendPeriod = std::min(std::chrono::milliseconds{100}, kDwell / 5);

std::atomic<bool> g_shutdown_requested{false};

void SignalHandler(int signum)
{
    if ((signum == SIGINT) || (signum == SIGTERM))
    {
        g_shutdown_requested.store(true, std::memory_order_release);
    }
}

/// The provider: one skeleton, its state, and counters for the final summary.
class CyclingProvider
{
  public:
    explicit CyclingProvider(ProbeSkeleton skeleton) : skeleton_{std::move(skeleton)} {}

    bool Offer(std::uint32_t cycle)
    {
        Log(cycle) << "OfferService begin" << std::endl;
        const auto result = skeleton_.OfferService();
        if (!result.has_value())
        {
            ++failures_;
            score::mw::log::LogError() << "[cycling] " << kInstance << " OfferService failed: "
                                       << result.error().Message();
            Log(cycle) << "OfferService end: FAILED" << std::endl;
            return false;
        }
        ++offer_marker_;
        sequence_ = 0U;
        offered_ = true;
        Log(cycle) << "OfferService end: ok, offer " << offer_marker_ << std::endl;
        return true;
    }

    void StopOffer(std::uint32_t cycle)
    {
        // Sending happens only in SendFor() on this thread, so nothing is sending now.
        Log(cycle) << "StopOfferService begin" << std::endl;
        skeleton_.StopOfferService();
        offered_ = false;
        Log(cycle) << "StopOfferService end" << std::endl;
    }

    /// Stays in the current state for `duration`; sends every kSendPeriod while offered.
    /// False if a shutdown was requested.
    bool StayFor(std::chrono::milliseconds duration)
    {
        const auto end = std::chrono::steady_clock::now() + duration;
        while (std::chrono::steady_clock::now() < end)
        {
            if (g_shutdown_requested.load(std::memory_order_acquire))
            {
                return false;
            }
            if (offered_)
            {
                SendBoth();
            }
            std::this_thread::sleep_until(std::min(end, std::chrono::steady_clock::now() + kSendPeriod));
        }
        return true;
    }

    bool IsOffered() const noexcept { return offered_; }
    std::uint32_t Offers() const noexcept { return offer_marker_; }
    std::uint64_t Sent() const noexcept { return sent_; }
    std::uint64_t Failures() const noexcept { return failures_; }

    /// Cycle label for the StopOfferService() at shutdown.
    static constexpr std::uint32_t kShutdown = 0xFFFFFFFFU;

  private:
    std::ostream& Log(std::uint32_t cycle)
    {
        if (cycle == kShutdown)
        {
            return std::cout << "[cycling] " << kInstance << " shutdown: ";
        }
        return std::cout << "[cycling] " << kInstance << " cycle " << cycle << "/" << kCycles << ": ";
    }

    void SendBoth()
    {
        ++sequence_;
        auto door = skeleton_.DoorEvent_.Allocate();
        auto probe = skeleton_.ProbeEvent_.Allocate();
        if (!door.has_value() || !probe.has_value())
        {
            ++failures_;
            score::mw::log::LogError() << "[cycling] " << kInstance << " Allocate failed in offer " << offer_marker_;
            return;
        }
        auto door_sample = std::move(door).value();
        door_sample->door_id = static_cast<std::uint8_t>(offer_marker_ & 0xFFU);
        door_sample->is_open = (sequence_ % 2U) == 1U;
        auto probe_sample = std::move(probe).value();
        *probe_sample = AlignmentProbe{};
        probe_sample->u8_first = static_cast<std::uint8_t>(sequence_ & 0xFFU);
        probe_sample->u32 = (offer_marker_ << 16U) | (sequence_ & 0xFFFFU);
        probe_sample->u8_second = 0x77U;
        probe_sample->u16 = 0x5566U;
        probe_sample->u64 = 0x8899AABBCCDDEEFFULL;
        probe_sample->flag = door_sample->is_open;

        const bool door_sent = skeleton_.DoorEvent_.Send(std::move(door_sample)).has_value();
        const bool probe_sent = skeleton_.ProbeEvent_.Send(std::move(probe_sample)).has_value();
        if (!door_sent || !probe_sent)
        {
            ++failures_;
            score::mw::log::LogError() << "[cycling] " << kInstance << " Send failed in offer " << offer_marker_;
            return;
        }
        ++sent_;
        std::cout << "[cycling] " << kInstance << " sent offer=" << offer_marker_ << " seq=" << sequence_ << std::endl;
    }

    ProbeSkeleton skeleton_;
    bool offered_{false};
    std::uint32_t offer_marker_{0U};
    std::uint32_t sequence_{0U};
    std::uint64_t sent_{0U};
    std::uint64_t failures_{0U};
};

}  // namespace

int main(int argc, char* argv[])
{
    if (argc != 2)
    {
        std::cerr << "Usage: " << argv[0] << " <path/to/mw_com_config.json>\n";
        return EXIT_FAILURE;
    }
    std::signal(SIGINT, SignalHandler);
    std::signal(SIGTERM, SignalHandler);

    score::mw::com::runtime::InitializeRuntime(
        score::mw::com::runtime::RuntimeConfiguration{score::filesystem::Path{std::string{argv[1]}}});

    auto specifier = score::mw::com::InstanceSpecifier::Create(std::string{kInstance});
    if (!specifier.has_value())
    {
        score::mw::log::LogError() << "[cycling] InstanceSpecifier::Create failed: " << specifier.error().Message();
        return EXIT_FAILURE;
    }
    auto skeleton = ProbeSkeleton::Create(specifier.value());
    if (!skeleton.has_value())
    {
        score::mw::log::LogError() << "[cycling] Skeleton::Create failed: " << skeleton.error().Message();
        return EXIT_FAILURE;
    }
    CyclingProvider provider{std::move(skeleton).value()};

    std::cout << "[cycling] " << kInstance << " variant: starts " << (kStartOffered ? "offered" : "unavailable")
              << ", dwell " << kDwell.count() << " ms, " << kCycles << " cycles, then stays offered" << std::endl;

    // A full cycle has two periods; each period ends with a toggle. After 2 * kCycles toggles the
    // state is the start state again.
    bool running = !kStartOffered || provider.Offer(0U);
    for (std::uint32_t toggle = 0U; running && (toggle < (2U * kCycles)); ++toggle)
    {
        const std::uint32_t cycle = (toggle / 2U) + 1U;
        running = provider.StayFor(kDwell);
        if (!running)
        {
            break;
        }
        if (provider.IsOffered())
        {
            provider.StopOffer(cycle);
        }
        else
        {
            (void)provider.Offer(cycle);
        }
    }

    if (running)
    {
        if (!provider.IsOffered())
        {
            (void)provider.Offer(kCycles + 1U);
        }
        std::cout << "[cycling] " << kInstance << " finished " << kCycles << " cycles: stays offered (offer "
                  << provider.Offers() << ")" << std::endl;
        while (provider.StayFor(std::chrono::milliseconds{1000}))
        {
        }
    }

    if (provider.IsOffered())
    {
        provider.StopOffer(CyclingProvider::kShutdown);
    }
    std::cout << "[cycling] " << kInstance << " Shutting down: " << provider.Offers() << " offers, "
              << provider.Sent() << " samples sent, " << provider.Failures() << " API failures." << std::endl;
    return EXIT_SUCCESS;
}
