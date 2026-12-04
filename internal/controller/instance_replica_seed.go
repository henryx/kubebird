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

package controller

import (
	"fmt"
	"path"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

// Seeding sync replicas (TODO.md, section 4). A seed holds the primary
// and every target replica in a "replica-seed" init container while the
// operator copies the database files from one to the other over exec
// (execRelay):
//   - the primary's runs after security-database-init, so its server isn't
//     running and a raw copy of every file (the security database
//     included) is consistent and keeps the database GUID; its server only
//     starts once the replicas hold their copies, with a replication.conf
//     already listing them (see replicaTargets), so no write is missed;
//   - a replica's installs the copies before its own server starts, which
//     is the only way to replace its security database.
//
// Confirmed against the 4.0.3 and 5.0.4 images (TODO.md, Phase 0): a raw
// copy of a cleanly stopped database, chowned to firebird, then marked with
// an embedded gfix -replica read_only, streams rows, DDL and users. A
// shadow's file isn't copied: the first attach to the copy fails but drops
// the shadow (gfix -kill, whose failure is ignored), after which gfix
// -replica read_only succeeds.
const (
	// replicaSeedDoneMarkerPrefix, followed by the seed's ID
	// (status.replication.seedID), names the marker on the primary's data
	// PVC the operator writes once every replica holds its copy, letting
	// the primary's server start.
	replicaSeedDoneMarkerPrefix = ".kubebird-seed-done-"

	// replicaSeedDirName is the directory on a replica's data PVC the
	// operator copies the databases into, as "<file>.partial" renamed to
	// "<file>" once its checksum matches the primary's.
	replicaSeedDirName = ".kubebird-seed"

	// replicaSeedManifestName, in replicaSeedDirName, lists the copied
	// files, one name per line. The operator writes it last, once every
	// file is verified: it's what the replica's init container waits for.
	replicaSeedManifestName = "complete"

	// replicaSeedPollSeconds is how often the init containers look for the
	// marker or manifest they wait for.
	replicaSeedPollSeconds = 2

	binGfix = "gfix"

	// fileOwner owns the database files the Firebird server opens.
	fileOwner = "firebird:firebird"
)

var (
	// replicaSeedDir is replicaSeedDirName's path in a replica's pod.
	replicaSeedDir = path.Join(primaryDataMountPath, replicaSeedDirName)
	// replicaSeedManifest is replicaSeedManifestName's path in a replica's
	// pod.
	replicaSeedManifest = path.Join(replicaSeedDir, replicaSeedManifestName)
)

// replicaSeedDoneMarker returns the path, in the primary's pod, of the
// marker ending the copy window of the seed with the given ID.
func replicaSeedDoneMarker(seedID string) string {
	return path.Join(primaryDataMountPath, replicaSeedDoneMarkerPrefix+seedID)
}

// primaryReplicaSeedScript holds the primary's pod until the seed with the
// given ID is done. The ID stays in the pod template after the seed ends,
// so a later restart finds its marker and goes straight on: finishing a
// seed doesn't restart the primary. Markers of other seeds are removed
// first, so none is ever mistaken for this one's.
func primaryReplicaSeedScript(seedID string) string {
	return fmt.Sprintf(`set -e
DONE=%[1]s
for f in %[2]s*; do
	if [ -e "$f" ] && [ "$f" != "$DONE" ]; then
		rm -f "$f"
	fi
done
if [ -f "$DONE" ]; then
	echo "Replica seed %[3]s already done"
	exit 0
fi
echo "Waiting for the operator to copy the databases to the replicas (seed %[3]s)"
while [ ! -f "$DONE" ]; do
	sleep %[4]d
done
echo "Replica seed %[3]s done, starting the server"
`, shellQuote(replicaSeedDoneMarker(seedID)), shellQuote(path.Join(primaryDataMountPath, replicaSeedDoneMarkerPrefix)),
		seedID, replicaSeedPollSeconds)
}

// replicaSeedScript installs the databases the operator copied into a
// replica, before its server starts: it waits for the manifest, then moves
// every file it lists into place, chowns it, drops a shadow whose file
// isn't there (gfix -kill fails doing so, hence the ignored status) and
// marks it a read-only replica, and finally writes replicaSeededMarker,
// which the readiness probe waits for. A replica already seeded goes
// straight on; to seed it again, the operator removes the marker and
// restarts it. Every step can run again, so a container stopped midway
// resumes where it was on its next start.
func replicaSeedScript() string {
	return fmt.Sprintf(`set -e
SEED=%[1]s
MANIFEST=%[2]s
DATA=%[3]s
if [ -f %[4]s ]; then
	echo "Replica already seeded"
	exit 0
fi
mkdir -p "$SEED"
if [ ! -f "$MANIFEST" ]; then
	echo "Waiting for the operator to copy the primary's databases"
	while [ ! -f "$MANIFEST" ]; do
		sleep %[5]d
	done
fi
while IFS= read -r name; do
	case "$name" in
	'') continue ;;
	*/*|.*) echo "Refusing to install $name: not a database file name" >&2; exit 1 ;;
	esac
	if [ -f "$SEED/$name" ]; then
		mv -f "$SEED/$name" "$DATA/$name"
	elif [ ! -f "$DATA/$name" ]; then
		echo "The seed has no copy of $name" >&2
		exit 1
	fi
	chown %[6]s "$DATA/$name"
	%[7]s %[8]s %[9]s -kill "$DATA/$name" >/dev/null 2>&1 || true
	%[7]s %[8]s %[9]s -replica read_only "$DATA/$name"
	echo "Installed $name"
done < "$MANIFEST"
rm -rf "$SEED"
touch %[4]s
echo "Replica seeded"
`, shellQuote(replicaSeedDir), shellQuote(replicaSeedManifest), shellQuote(primaryDataMountPath),
		shellQuote(replicaSeededMarker), replicaSeedPollSeconds, fileOwner, binGfix, flagUser, sysdbaUsername)
}

// forgetReplicaSeed clears status.replication.seedID and seed, for a fresh
// primary PVC (the major upgrade's Restoring stage): it holds no done
// marker, so the primary's replica-seed init container would wait for one
// forever, and the replicas need seeding anew anyway.
func forgetReplicaSeed(instance *kubebirdv1.Instance) {
	if instance.Status.Replication == nil {
		return
	}
	instance.Status.Replication.SeedID = ""
	instance.Status.Replication.Seed = nil
}
