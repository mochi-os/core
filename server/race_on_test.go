// Mochi server: whether the tests run under the race detector.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

//go:build race

package main

// race_detector is whether the tests run under the race detector, which runs
// them several times slower: a test whose bound is a production deadline over
// a lot of work gives it room then, rather than measure the detector.
const race_detector = true
