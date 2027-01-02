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

use std::collections::HashSet;
use std::sync::Mutex;

/// The worker reaps orphaned descendants but must leave these children to their owners.
/// A persistent worker may go unpolled for a long time, and a busy worker can delay a wait.
static OWNED: Mutex<Option<HashSet<u32>>> = Mutex::new(None);

/// A child this process owns, for as long as the guard lives.
#[derive(Debug)]
pub struct OwnedChild(Option<u32>);

impl OwnedChild {
    /// Registers a child until the owner collects its exit status or drops the handle.
    /// A child that exited during spawn has no PID to register.
    pub fn new(pid: Option<u32>) -> Self {
        if let Some(pid) = pid {
            OWNED
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get_or_insert_with(HashSet::new)
                .insert(pid);
        }
        Self(pid)
    }
}

impl Drop for OwnedChild {
    fn drop(&mut self) {
        if let Some(pid) = self.0
            && let Some(owned) = OWNED
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .as_mut()
        {
            owned.remove(&pid);
        }
    }
}

#[cfg(target_os = "linux")]
pub fn is_owned(pid: u32) -> bool {
    OWNED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .as_ref()
        .is_some_and(|owned| owned.contains(&pid))
}
