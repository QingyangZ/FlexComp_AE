//
// Created by Trae on 2023-11-20.
// Copyright (c) 2023 The dLSM Authors. All rights reserved.
//

#ifndef DSLM_SYNC_TIMER_H
#define DSLM_SYNC_TIMER_H

#include <chrono>
#include <iostream>

namespace utils {

class SyncTimer {
 public:
  SyncTimer() : start_time_point_(Clock::now()) {}

  void Reset() {
    start_time_point_ = Clock::now();
  }

  double ElapsedMicroseconds() {
    Duration span;
    Clock::time_point t = Clock::now();
    span = std::chrono::duration_cast<Duration>(t - start_time_point_);
    return span.count();
  }

  void PrintElapsed(const std::string& prefix) {
    fprintf(stderr, "%s: %f us\n", prefix.c_str(), ElapsedMicroseconds());
    std::fflush(stderr);
  }

 private:
  typedef std::chrono::high_resolution_clock Clock;
  typedef std::chrono::duration<double, std::micro> Duration;

  Clock::time_point start_time_point_;
};

} // namespace utils

#endif // DSLM_SYNC_TIMER_H