// Copyright 2026 Trace Machina, Inc. All rights reserved.
//
// Licensed under the Functional Source License, Version 1.1, Apache 2.0 Future License (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    See LICENSE file for details
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

/// Bucket boundaries, in seconds, of `cache.evict.age`: how long an entry had
/// gone unaccessed when an evicting map removed it. They run from a minute,
/// for a store churning faster than its working set, to ninety days, for a
/// large store whose oldest entries are long idle.
pub const CACHE_EVICTED_AGE_BOUNDARIES_SECONDS: [f64; 14] = [
    60.0,        // 1 minute
    300.0,       // 5 minutes
    900.0,       // 15 minutes
    3_600.0,     // 1 hour
    10_800.0,    // 3 hours
    21_600.0,    // 6 hours
    43_200.0,    // 12 hours
    86_400.0,    // 1 day
    172_800.0,   // 2 days
    259_200.0,   // 3 days
    604_800.0,   // 7 days
    1_209_600.0, // 14 days
    2_592_000.0, // 30 days
    7_776_000.0, // 90 days
];

/// Buck2 writes a configuration ID as sixteen hexadecimal digits before the package.
/// Only strip components of this width so ordinary package names survive.
pub const BUCK2_CONFIG_HASH_LEN: usize = 16;
