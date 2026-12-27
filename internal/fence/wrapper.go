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

package fence

import (
	"fmt"
	"time"
)

// DefaultImage is the fencing sidecar's image the operator runs, unless told
// otherwise. A released operator must name a released sidecar here
// (docs/design/release.md).
const DefaultImage = "quay.io/kubebird/fence:1.0.0"

// ServerStopTimeout is how long the wrapper lets a fenced server stop
// cleanly before killing it. Fencing's W (60s) must outlast LeaseDuration
// plus this and the wrapper's one second checks.
const ServerStopTimeout = 20 * time.Second

// WrapperCommand is the Firebird container's command next to a fencing
// sidecar: tini, as in the image, running wrapperScript.
func WrapperCommand() []string {
	return []string{"tini", "--", "sh", "-c", wrapperScript(PermitFile)}
}

// LivenessCommand is the liveness probe of a Firebird container running
// WrapperCommand: the server accepts connections on port, or is held
// without a valid permit, which restarting the container wouldn't change.
// bash, which the image's entrypoint needs too, is what can connect.
func LivenessCommand(port int) []string {
	return []string{"bash", "-c", livenessScript(PermitFile, port)}
}

func livenessScript(permit string, port int) string {
	return allowedFunction(permit) + fmt.Sprintf("allowed || exit 0\nexec 3<>/dev/tcp/127.0.0.1/%d\n", port)
}

// allowedFunction is the shell function telling whether permit (see
// Permit) lets the server run.
func allowedFunction(permit string) string {
	return fmt.Sprintf(`PERMIT='%[1]s'
allowed() {
	id= until=
	{ read -r id until < "$PERMIT"; } 2>/dev/null || return 1
	case "$until" in ''|*[!0-9]*) return 1 ;; esac
	read -r boot < %[2]s || return 1
	[ "$id" = "$boot" ] || return 1
	read -r now idle < %[3]s || return 1
	[ "${now%%%%.*}" -lt "$until" ]
}
`, permit, bootIDFile, uptimeFile)
}

// wrapperScript runs the image's entrypoint, and so the server, only while
// permit (see Permit) allows it, checking every second. Without a valid
// permit it holds, keeping the container running: the kubelet would
// restart one that exits with a growing delay.
//
// It stops the server by signalling fbguard, and waits for the firebird
// process to be gone: signalled itself, the image's entrypoint exits at
// once, without waiting for them. A stop that takes longer than
// ServerStopTimeout is a kill. An entrypoint still setting up has no
// fbguard to signal: the loop catches it as soon as it starts. The same
// stop runs when the pod is deleted (SIGTERM). A server that exits by
// itself ends the container, as without the wrapper.
func wrapperScript(permit string) string {
	return allowedFunction(permit) + fmt.Sprintf(`stop_server() {
	waited=0
	signalled=
	while kill -0 "$server" 2>/dev/null || pgrep -x firebird >/dev/null; do
		if [ "$waited" -ge %[1]d ]; then
			echo "Killing the Firebird server: it didn't stop within %[1]d seconds"
			pkill -KILL -x fbguard
			pkill -KILL -x firebird
			kill -KILL "$server" 2>/dev/null
		elif [ -z "$signalled" ] && pkill -TERM -x fbguard; then
			signalled=1
		fi
		sleep 1
		waited=$((waited + 1))
	done
	wait "$server"
	echo "Stopped the Firebird server"
}
stopping=
trap 'stopping=1' TERM INT
while :; do
	held=
	until allowed; do
		[ -z "$stopping" ] || exit 0
		[ -n "$held" ] || echo "Holding the Firebird server: no valid permit"
		held=1
		sleep 1
	done
	[ -z "$stopping" ] || exit 0
	entrypoint.sh firebird &
	server=$!
	while kill -0 "$server" 2>/dev/null; do
		if [ -n "$stopping" ]; then
			stop_server
			exit 0
		fi
		if ! allowed; then
			echo "Fencing the Firebird server: its permit expired or was revoked"
			stop_server
			continue 2
		fi
		sleep 1
	done
	wait "$server"
	exit $?
done
`, int(ServerStopTimeout/time.Second))
}
