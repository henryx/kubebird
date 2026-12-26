/*
Copyright 2026 Enrico Bianchi.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package fence holds what keeps an Instance's primary from serving once
// another member may have taken its role
// (docs/design/replication-research.md, section 6, "Fencing"): the Lease
// renewal run by the fencing sidecar (cmd/fence), the wrapper running the
// Firebird server next to it, and the permit file between the two.
package fence

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const (
	// PermitDir is where the emptyDir shared by the sidecar and the
	// Firebird container is mounted, and PermitFile the permit in it.
	PermitDir  = "/run/kubebird-fence"
	PermitFile = PermitDir + "/permit"

	uptimeFile = "/proc/uptime"
	bootIDFile = "/proc/sys/kernel/random/boot_id"
)

// Permit lets the server run until a moment of the node's uptime. It's one
// line, "<boot id> <uptime in seconds>": it expires by itself, so the
// server is fenced too when the sidecar dies or hangs; the uptime, which
// both containers read from the same kernel, never jumps like the wall
// clock; and the boot ID voids a permit left in the emptyDir by a node
// reboot, after which the uptime starts again from 0.
type Permit struct {
	path   string
	bootID string
}

// NewPermit returns the permit at path, on this boot of the node.
func NewPermit(path string) (*Permit, error) {
	id, err := os.ReadFile(bootIDFile)
	if err != nil {
		return nil, fmt.Errorf("failed to read the node's boot ID: %w", err)
	}
	return &Permit{path: path, bootID: strings.TrimSpace(string(id))}, nil
}

// Grant lets the server run until the given uptime, rounded down to the
// second.
func (p *Permit) Grant(until time.Duration) error {
	return p.write(int64(until / time.Second))
}

// Revoke stops the server at the wrapper's next check.
func (p *Permit) Revoke() error {
	return p.write(0)
}

// write replaces the permit through a rename, so the wrapper never reads a
// partial one.
func (p *Permit) write(until int64) error {
	tmp := filepath.Join(filepath.Dir(p.path), "."+filepath.Base(p.path)+".tmp")
	if err := os.WriteFile(tmp, fmt.Appendf(nil, "%s %d\n", p.bootID, until), 0o644); err != nil {
		return fmt.Errorf("failed to write the permit: %w", err)
	}
	if err := os.Rename(tmp, p.path); err != nil {
		return fmt.Errorf("failed to replace the permit: %w", err)
	}
	return nil
}

// Uptime returns how long ago the node booted.
func Uptime() (time.Duration, error) {
	content, err := os.ReadFile(uptimeFile)
	if err != nil {
		return 0, fmt.Errorf("failed to read the node's uptime: %w", err)
	}
	first, _, _ := strings.Cut(string(content), " ")
	seconds, err := strconv.ParseFloat(first, 64)
	if err != nil {
		return 0, fmt.Errorf("failed to parse the node's uptime: %w", err)
	}
	return time.Duration(seconds * float64(time.Second)), nil
}
