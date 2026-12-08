/*
 * Copyright 2023 SentinelOne, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// Package testleak makes a package's tests fail when they leave goroutines
// behind. Each package that starts goroutines calls VerifyTestMain from its
// TestMain. It is imported by _test.go files only, so go.uber.org/goleak is
// not part of what pkg/ exports.
package testleak

import (
	"testing"

	"go.uber.org/goleak"
)

// VerifyTestMain runs the tests of m and fails them when a goroutine is
// still running afterwards, apart from those that extra ignores. It calls
// os.Exit. Fuzz coordinator and worker processes run it as well: their
// harnesses stop everything they start, so it finds nothing there.
func VerifyTestMain(m *testing.M, extra ...goleak.Option) {
	goleak.VerifyTestMain(m, extra...)
}
