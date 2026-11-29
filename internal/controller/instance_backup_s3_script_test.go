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
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

// awsStub is a stand-in AWS CLI keeping the bucket's objects as files
// under $STUB_S3 ("s3://<bucket>/<key>", or bucket and key, is
// "$STUB_S3/<bucket>/<key>"). It appends every call to $AWS_LOG, one line
// per call, and supports what the scripts use: s3api head-bucket,
// put-object (empty, and with --if-none-match failing like a server
// refusing it when the object exists, the check and create being atomic
// thanks to noclobber) and list-objects-v2 (keys as tab-separated text,
// "None" when there's none, only those right under the prefix with
// --delimiter); s3 mb, cp from stdin, mv, rm and sync (from or to the
// store, honouring --exclude, whose "*" matches "/" too, as the AWS CLI's
// does). Setting STUB_FAIL_<OPERATION> (HEAD, PUT, LIST, MB, CP, MV, RM or
// SYNC) makes that operation fail, after reading its stdin for cp.
const awsStub = `
[ "$1" != --no-verify-ssl ] || shift
echo "$*" >> "$AWS_LOG"
svc=$1; cmd=$2; shift 2
p() { case "$1" in s3://*) echo "$STUB_S3/${1#s3://}" ;; *) echo "$1" ;; esac; }
P1=; P2=; EXCL=; BUCKET=; KEY=; PREFIX=; INM=; DELIM=
while [ $# -gt 0 ]; do
  case "$1" in
    --bucket) BUCKET=$2; shift 2 ;;
    --key) KEY=$2; shift 2 ;;
    --prefix) PREFIX=$2; shift 2 ;;
    --if-none-match) INM=1; shift 2 ;;
    --delimiter) DELIM=1; shift 2 ;;
    --query|--output|--metadata) shift 2 ;;
    --exclude) EXCL="$EXCL
$2"; shift 2 ;;
    --*) shift ;;
    *) if [ -z "$P1" ]; then P1=$1; else P2=$1; fi; shift ;;
  esac
done
case "$cmd" in
  head-bucket) op=HEAD ;; put-object) op=PUT ;; list-objects-v2) op=LIST ;;
  *) op=$(echo "$cmd" | tr a-z A-Z) ;;
esac
if [ -n "$(eval "echo \${STUB_FAIL_$op:-}")" ]; then
  [ "$cmd" != cp ] || cat > /dev/null
  echo "aws: [ERROR]: stub $cmd failure" >&2
  exit 1
fi
excluded() {
  while IFS= read -r pat; do
    [ -n "$pat" ] || continue
    case "$1" in $pat) return 0 ;; esac
  done <<EOF
$EXCL
EOF
  return 1
}
case "$cmd" in
  head-bucket) [ -d "$STUB_S3/$BUCKET" ] ;;
  mb) mkdir -p "$(p "$P1")" ;;
  put-object)
    f="$STUB_S3/$BUCKET/$KEY"
    mkdir -p "$(dirname "$f")"
    if [ -n "$INM" ]; then
      if ! (set -C; : > "$f") 2>/dev/null; then
        echo "aws: [ERROR]: An error occurred (PreconditionFailed) when calling the PutObject operation: At least one of the pre-conditions you specified did not hold" >&2
        exit 254
      fi
    else
      : > "$f"
    fi
    echo '{"ETag": "stub"}' ;;
  list-objects-v2)
    d="$STUB_S3/$BUCKET"
    KEYS=$( [ -d "$d" ] && cd "$d" && find . -type f | sed 's|^\./||' | sort | while IFS= read -r k; do
      case "$k" in "$PREFIX"*) ;; *) continue ;; esac
      if [ -n "$DELIM" ]; then case "${k#"$PREFIX"}" in */*) continue ;; esac; fi
      echo "$k"
    done | tr '\n' '\t' | sed 's/\t$//')
    if [ -z "$KEYS" ]; then echo None; else echo "$KEYS"; fi ;;
  cp)
    [ "$P1" = - ] || { echo "aws: [ERROR]: stub cp only reads stdin" >&2; exit 1; }
    f=$(p "$P2"); mkdir -p "$(dirname "$f")"; cat > "$f" ;;
  mv) mv "$(p "$P1")" "$(p "$P2")" ;;
  rm) rm -f "$(p "$P1")" ;;
  sync)
    src=$(p "$P1"); dst=$(p "$P2")
    [ -d "$src" ] || exit 0
    for rel in $(cd "$src" && find . -type f | sed 's|^\./||'); do
      excluded "$rel" && continue
      mkdir -p "$(dirname "$dst/$rel")"
      cp "$src/$rel" "$dst/$rel"
    done ;;
  *) echo "aws: [ERROR]: unsupported stub command $svc $cmd" >&2; exit 1 ;;
esac
`

// gbakStub is a stand-in gbak for the streaming scripts: it appends its
// arguments to $GBAK_LOG, prints a fake backup (holding its last-but-one
// argument, the database, when streaming to stdout) and fails, after
// printing part of it, when STUB_GBAK_FAIL is set.
const gbakStub = `
echo "$*" >> "$GBAK_LOG"
echo "backup of $*"
[ -z "$STUB_GBAK_FAIL" ] || exit 1
echo complete
`

// s3ScriptRun runs a rendered AWS CLI script under sh with the stub AWS CLI
// (and gbak) on PATH, and in place of streamingAWSBin, and the backup and
// primary volumes and the store moved into temporary directories.
type s3ScriptRun struct {
	t       *testing.T
	bin     string
	volume  string
	primary string
	store   string
	tmp     string
	gbakLog string
	awsLog  string
}

func newS3ScriptRun(t *testing.T) *s3ScriptRun {
	t.Helper()
	bin := t.TempDir()
	writeStub(t, bin, binAWS, awsStub)
	writeStub(t, bin, binGbak, gbakStub)
	logs := t.TempDir()
	return &s3ScriptRun{
		t: t, bin: bin, volume: t.TempDir(), primary: t.TempDir(), store: t.TempDir(), tmp: t.TempDir(),
		gbakLog: filepath.Join(logs, "gbak.log"), awsLog: filepath.Join(logs, "aws.log"),
	}
}

// path returns where a path under the backup or primary volume, the
// streaming AWS CLI's directory or /tmp lands in the test.
func (r *s3ScriptRun) path(p string) string {
	return strings.NewReplacer(
		backupDataMountPath, r.volume,
		primaryDataMountPath, r.primary,
		streamingAWSDir, r.bin,
		"/tmp/", r.tmp+"/",
	).Replace(p)
}

// object returns the file holding the object at key, relative to
// instance's prefix in testS3Bucket.
func (r *s3ScriptRun) object(key string) string {
	return filepath.Join(r.store, testS3Bucket, "default", "test", key)
}

// writeObject creates the object at key (see object) holding content.
func (r *s3ScriptRun) writeObject(key, content string) {
	r.t.Helper()
	writeTestFile(r.t, r.object(key), content)
}

// objects lists every object's key under instance's prefix, sorted.
func (r *s3ScriptRun) objects() []string {
	r.t.Helper()
	root := filepath.Join(r.store, testS3Bucket, "default", "test")
	var keys []string
	_ = filepath.Walk(root, func(p string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			rel, _ := filepath.Rel(root, p)
			keys = append(keys, rel)
		}
		return nil
	})
	slices.Sort(keys)
	return keys
}

// calls returns the stub AWS CLI's logged calls.
func (r *s3ScriptRun) calls() string {
	data, err := os.ReadFile(r.awsLog)
	if err != nil && !os.IsNotExist(err) {
		r.t.Fatal(err)
	}
	return string(data)
}

func (r *s3ScriptRun) run(script string, env ...string) (out string, ok bool) {
	r.t.Helper()
	cmd := exec.Command("sh", "-c", r.path(script))
	cmd.Env = append(os.Environ(), append([]string{
		"PATH=" + r.bin + ":" + os.Getenv("PATH"),
		"STUB_S3=" + r.store,
		"AWS_LOG=" + r.awsLog,
		"AWS_CONFIG_FILE=" + filepath.Join(r.tmp, "aws-config"),
		"GBAK_LOG=" + r.gbakLog,
		"AWS_ACCESS_KEY_ID=key",
		"AWS_SECRET_ACCESS_KEY=secret",
	}, env...)...)
	output, err := cmd.CombinedOutput()
	return string(output), err == nil
}

// writeTestFile creates file, and its directory, holding content.
func writeTestFile(t *testing.T, file, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// testTimestamp renders t as a scheduled backup timestamp.
func testTimestamp(t time.Time) string {
	return t.UTC().Format("20060102T150405Z")
}

// s3ScriptTestInstance returns s3TestInstance with an s3 destination
// reaching the stub with credentials.
func s3ScriptTestInstance() (*kubebirdv1.Instance, *kubebirdv1.S3BackupSpec) {
	s3 := &kubebirdv1.S3BackupSpec{Bucket: testS3Bucket, Endpoint: testS3Endpoint, ForcePathStyle: true,
		Credentials: kubebirdv1.S3CredentialsSpec{SecretRef: testS3Credentials}}
	return s3TestInstance(s3), s3
}

func TestS3UploadScript(t *testing.T) {
	instance, s3 := s3ScriptTestInstance()
	script := s3UploadScript(instance, s3, backupFrequencyHour, retentionDuration{amount: 2, unit: 'h'})
	now := time.Now()
	recent, old := testTimestamp(now.Add(-time.Hour)), testTimestamp(now.Add(-3*time.Hour))
	inflight := testTimestamp(now)

	t.Run("syncs the frequency's backups, then prunes the expired objects", func(t *testing.T) {
		r := newS3ScriptRun(t)
		dir := r.path(scheduledBackupDir(backupFrequencyHour))
		writeTestFile(t, filepath.Join(dir, "a-"+recent+".fbk.gz"), "recent")
		writeTestFile(t, filepath.Join(dir, scheduledBackupPoolPrefix+recent, "a-level0.nbk"), "pool")
		// Another run, still in flight: its claim and files stay out.
		writeTestFile(t, filepath.Join(dir, scheduledBackupClaimPrefix+inflight), "")
		writeTestFile(t, filepath.Join(dir, "a-"+inflight+".fbk"), "half")
		writeTestFile(t, filepath.Join(dir, scheduledBackupPoolPrefix+recent, "a-level1-"+inflight+".nbk"), "half")
		// Expired in the bucket: pruned, unlike objects not named like backups.
		r.writeObject("hour/a-"+old+".fbk", "old")
		r.writeObject("hour/a-"+old+".fbk.partial", "old")
		r.writeObject("hour/"+scheduledBackupPoolPrefix+old+"/a-level0.nbk", "old")
		r.writeObject("hour/"+scheduledBackupClaimPrefix+old, "")
		r.writeObject("hour/notes.txt", "keep")

		out, ok := r.run(script)
		if !ok {
			t.Fatalf("script failed:\n%s", out)
		}
		want := []string{
			"hour/a-" + recent + ".fbk.gz",
			"hour/notes.txt",
			"hour/" + scheduledBackupPoolPrefix + recent + "/a-level0.nbk",
		}
		if got := r.objects(); strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Errorf("objects =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
		calls := r.calls()
		for _, want := range []string{
			"s3api head-bucket --bucket " + testS3Bucket,
			"--metadata Firebird-Version=" + testVersion,
		} {
			if !strings.Contains(calls, want) {
				t.Errorf("calls missing %q:\n%s", want, calls)
			}
		}
	})

	t.Run("fails without pruning when the upload fails", func(t *testing.T) {
		r := newS3ScriptRun(t)
		writeTestFile(t, filepath.Join(r.path(scheduledBackupDir(backupFrequencyHour)), "a-"+recent+".fbk"), "recent")
		r.writeObject("hour/a-"+old+".fbk", "old")
		if out, ok := r.run(script, "STUB_FAIL_SYNC=1"); ok {
			t.Fatalf("script succeeded:\n%s", out)
		}
		if got := r.objects(); len(got) != 1 {
			t.Errorf("objects = %v, want the expired one kept", got)
		}
	})

	t.Run("fails when the listing fails", func(t *testing.T) {
		r := newS3ScriptRun(t)
		if err := os.MkdirAll(r.path(scheduledBackupDir(backupFrequencyHour)), 0o755); err != nil {
			t.Fatal(err)
		}
		if out, ok := r.run(script, "STUB_FAIL_LIST=1"); ok {
			t.Fatalf("script succeeded:\n%s", out)
		}
	})
}

func TestS3BaseUploadScript(t *testing.T) {
	instance, s3 := s3ScriptTestInstance()
	script := s3BaseUploadScript(instance, s3, testVersion)

	r := newS3ScriptRun(t)
	writeTestFile(t, filepath.Join(r.path(instanceBackupDir()), "a.fbk"), "new")
	r.writeObject("base/a.fbk", "old")
	r.writeObject("base/security2.fbk", "older version")
	out, ok := r.run(script)
	if !ok || !strings.Contains(out, "Uploaded the backup") {
		t.Fatalf("script failed:\n%s", out)
	}
	if data, _ := os.ReadFile(r.object("base/a.fbk")); string(data) != "new" {
		t.Errorf("base/a.fbk = %q, want the new backup", data)
	}
	if _, err := os.Stat(r.object("base/security2.fbk")); err != nil {
		t.Errorf("an older version's backup was deleted: %v", err)
	}

	// Not best effort: the Pod fails, and is retried.
	for _, env := range []string{"STUB_FAIL_SYNC=1", "STUB_FAIL_MB=1"} {
		failed := newS3ScriptRun(t)
		writeTestFile(t, filepath.Join(failed.path(instanceBackupDir()), "a.fbk"), "new")
		if out, ok := failed.run(script, env); ok || strings.Contains(out, "Uploaded") {
			t.Errorf("%s: script succeeded or claimed to:\n%s", env, out)
		}
	}
}

func TestS3BootstrapScript(t *testing.T) {
	local, s3 := s3ScriptTestInstance()
	streaming := s3StreamingTestInstance(s3)

	for _, c := range []struct {
		name     string
		instance *kubebirdv1.Instance
	}{{"local", local}, {"streaming", streaming}} {
		script := s3BootstrapScript(c.instance, s3)
		base := func(r *s3ScriptRun) string { return r.path(instanceBackupDir()) }

		t.Run(c.name+": restores the base objects, leaving out partial ones", func(t *testing.T) {
			r := newS3ScriptRun(t)
			r.writeObject("base/a.fbk", "a")
			r.writeObject("base/security3.fbk", "security")
			r.writeObject("base/b.fbk.partial", "half")
			r.writeObject("hour/a-20000101T000000Z.fbk", "scheduled")
			out, ok := r.run(script)
			if !ok {
				t.Fatalf("script failed:\n%s", out)
			}
			entries, err := os.ReadDir(base(r))
			if err != nil {
				t.Fatal(err)
			}
			names := make([]string, 0, len(entries))
			for _, e := range entries {
				names = append(names, e.Name())
			}
			if strings.Join(names, ",") != "a.fbk,security3.fbk" {
				t.Errorf("base = %v, want a.fbk and security3.fbk", names)
			}
			if _, err := os.Stat(r.path(path.Join(backupDataMountPath, s3RestoreDirName))); !os.IsNotExist(err) {
				t.Errorf("the download directory is left behind: %v", err)
			}
		})

		t.Run(c.name+": does nothing when S3 holds no backup", func(t *testing.T) {
			r := newS3ScriptRun(t)
			out, ok := r.run(script)
			if !ok || !strings.Contains(out, "holds no backup") {
				t.Fatalf("script failed or didn't say so:\n%s", out)
			}
			if strings.Contains(r.calls(), "sync") {
				t.Errorf("synced without backups:\n%s", r.calls())
			}
		})

		t.Run(c.name+": fails, leaving no partial base, when the download fails", func(t *testing.T) {
			r := newS3ScriptRun(t)
			r.writeObject("base/a.fbk", "a")
			if out, ok := r.run(script, "STUB_FAIL_SYNC=1"); ok {
				t.Fatalf("script succeeded:\n%s", out)
			}
			if _, err := os.Stat(base(r)); !os.IsNotExist(err) {
				t.Errorf("base exists after a failed download: %v", err)
			}
		})

		t.Run(c.name+": fails instead of starting fresh when listing fails", func(t *testing.T) {
			r := newS3ScriptRun(t)
			if out, ok := r.run(script, "STUB_FAIL_LIST=1"); ok {
				t.Fatalf("script succeeded:\n%s", out)
			}
		})
	}

	t.Run("local: leaves a non-empty base directory alone", func(t *testing.T) {
		r := newS3ScriptRun(t)
		writeTestFile(t, filepath.Join(r.path(instanceBackupDir()), "a.fbk"), "local")
		r.writeObject("base/a.fbk", "s3")
		out, ok := r.run(s3BootstrapScript(local, s3))
		if !ok || !strings.Contains(out, "already holds backups") {
			t.Fatalf("script failed or didn't skip:\n%s", out)
		}
		if data, _ := os.ReadFile(filepath.Join(r.path(instanceBackupDir()), "a.fbk")); string(data) != "local" {
			t.Errorf("base/a.fbk = %q, want the local backup", data)
		}
	})

	t.Run("streaming: skips a primary volume already restored", func(t *testing.T) {
		r := newS3ScriptRun(t)
		writeTestFile(t, r.path(s3RestoredMarker), "")
		r.writeObject("base/a.fbk", "s3")
		out, ok := r.run(s3BootstrapScript(streaming, s3))
		if !ok || !strings.Contains(out, "already restored") {
			t.Fatalf("script failed or didn't skip:\n%s", out)
		}
		if r.calls() != "" {
			t.Errorf("the AWS CLI was called:\n%s", r.calls())
		}
	})
}

func TestS3ClaimTimestampScript(t *testing.T) {
	instance, s3 := s3ScriptTestInstance()
	claim := s3ClaimTimestampScript(binAWS, instance, s3, backupFrequencyHour)

	t.Run("skips timestamps taken or claimed, and drops its claim", func(t *testing.T) {
		r := newS3ScriptRun(t)
		now := time.Now()
		r.writeObject("hour/a-"+testTimestamp(now)+".fbk", "")
		r.writeObject("hour/a-"+testTimestamp(now.Add(time.Second))+".fbk.partial", "")
		r.writeObject("hour/"+scheduledBackupClaimPrefix+testTimestamp(now.Add(2*time.Second)), "")
		out, ok := r.run(claim + "echo \"TS=$TS\"\n")
		if !ok {
			t.Fatalf("script failed:\n%s", out)
		}
		ts := strings.TrimPrefix(strings.TrimSpace(out[strings.LastIndex(out, "TS="):]), "TS=")
		for i := 0; i <= 2; i++ {
			if ts == testTimestamp(now.Add(time.Duration(i)*time.Second)) {
				t.Errorf("TS = %s, taken %d seconds from the start", ts, i)
			}
		}
		if _, err := os.Stat(r.object("hour/" + scheduledBackupClaimPrefix + ts)); !os.IsNotExist(err) {
			t.Errorf("claim %s left behind: %v", ts, err)
		}
	})

	t.Run("fails when it can't claim for another reason", func(t *testing.T) {
		r := newS3ScriptRun(t)
		if out, ok := r.run(claim, "STUB_FAIL_PUT=1"); ok {
			t.Fatalf("script succeeded:\n%s", out)
		}
	})

	t.Run("gives runs started at once their own timestamps", func(t *testing.T) {
		r := newS3ScriptRun(t)
		script := claim + fmt.Sprintf("echo run | aws s3 cp - %q\"$TS\".fbk\n", s3URI(instance, s3, backupFrequencyHour)+"/a-")
		var wg sync.WaitGroup
		errs := make([]string, 3)
		for i := range errs {
			wg.Go(func() {
				if out, ok := r.run(script); !ok {
					errs[i] = out
				}
			})
		}
		wg.Wait()
		for _, e := range errs {
			if e != "" {
				t.Fatalf("run failed:\n%s", e)
			}
		}
		if got := r.objects(); len(got) != 3 {
			t.Errorf("objects = %v, want three backups and no claim", got)
		}
	})
}

func TestStreamingScheduledBackupScript(t *testing.T) {
	s3 := &kubebirdv1.S3BackupSpec{Bucket: testS3Bucket, Credentials: kubebirdv1.S3CredentialsSpec{SecretRef: testS3Credentials}}
	instance := s3StreamingTestInstance(s3)
	// The version recorded is the one the server reported, not the image tag.
	instance.Spec.Version = testLatestVersion
	instance.Status.FirebirdVersion = testFirebird5Version
	old := testTimestamp(time.Now().Add(-3 * time.Hour))

	t.Run("streams every database, then prunes the expired objects", func(t *testing.T) {
		r := newS3ScriptRun(t)
		r.writeObject("hour/a-"+old+".fbk", "old")
		// Listed last, so pruning parses its timestamp last: the run's own
		// claim must still be the one deleted on exit.
		recent := "hour/z-" + testTimestamp(time.Now().Add(-time.Hour)) + ".fbk"
		r.writeObject(recent, "recent")
		out, ok := r.run(streamingScheduledBackupScript(instance, s3, backupFrequencies[0]), "SYSDBA_PASSWORD=s3cr3t")
		if !ok {
			t.Fatalf("script failed:\n%s", out)
		}
		got := r.objects()
		if len(got) != 3 || got[2] != recent {
			t.Fatalf("objects = %v, want two backups and the recent one, no claim", got)
		}
		got = got[:2]
		if len(got) != 2 || !strings.HasPrefix(got[0], "hour/a-") || !strings.HasSuffix(got[0], ".fbk") ||
			strings.TrimPrefix(got[0], "hour/a-") != strings.TrimPrefix(got[1], "hour/b-") {
			t.Fatalf("objects = %v, want a's and b's backup of the same run, the expired one pruned", got)
		}
		data, _ := os.ReadFile(r.object(got[0]))
		wantData := "backup of -backup -se test/3050:service_mgr " + r.path(path.Join(primaryDataMountPath, "a.fdb")) +
			" stdout -user SYSDBA -password s3cr3t\ncomplete\n"
		if string(data) != wantData {
			t.Errorf("a's backup = %q, want %q", data, wantData)
		}
		if calls := r.calls(); !strings.Contains(calls, "s3 cp --only-show-errors --metadata Firebird-Version=5.0.4 -") {
			t.Errorf("calls don't record the detected version:\n%s", calls)
		}
	})

	t.Run("compresses the stream when compress is set", func(t *testing.T) {
		compressed := s3StreamingTestInstance(s3)
		compressed.Spec.Backup.Compress = true
		r := newS3ScriptRun(t)
		out, ok := r.run(streamingScheduledBackupScript(compressed, s3, backupFrequencies[0]))
		if !ok {
			t.Fatalf("script failed:\n%s", out)
		}
		got := r.objects()
		if len(got) != 2 || !strings.HasSuffix(got[0], ".fbk.gz") {
			t.Fatalf("objects = %v, want two .fbk.gz", got)
		}
		cmd := exec.Command("gzip", "-dc", r.object(got[0]))
		if data, err := cmd.Output(); err != nil || !strings.HasSuffix(string(data), "complete\n") {
			t.Errorf("gunzipped backup = %q, %v, want the whole backup", data, err)
		}
	})

	t.Run("fails, leaving no backup and pruning nothing, when gbak fails", func(t *testing.T) {
		r := newS3ScriptRun(t)
		r.writeObject("hour/a-"+old+".fbk", "old")
		if out, ok := r.run(streamingScheduledBackupScript(instance, s3, backupFrequencies[0]), "STUB_GBAK_FAIL=1"); ok {
			t.Fatalf("script succeeded after a failed gbak:\n%s", out)
		}
		if got := r.objects(); len(got) != 1 || got[0] != "hour/a-"+old+".fbk" {
			t.Errorf("objects = %v, want only the expired one, kept", got)
		}
	})

	t.Run("fails when the upload fails", func(t *testing.T) {
		r := newS3ScriptRun(t)
		if out, ok := r.run(streamingScheduledBackupScript(instance, s3, backupFrequencies[0]), "STUB_FAIL_MV=1"); ok {
			t.Fatalf("script succeeded after a failed rename:\n%s", out)
		}
	})
}

func TestStreamingBaseBackupScript(t *testing.T) {
	s3 := &kubebirdv1.S3BackupSpec{Bucket: testS3Bucket}
	instance := s3StreamingTestInstance(s3)
	// A major upgrade's backup, still with the version upgraded from.
	instance.Spec.Version = testFirebird4Version
	instance.Status.FirebirdVersion = testVersion
	script := streamingBaseBackupScript(instance, s3, testVersion)

	r := newS3ScriptRun(t)
	writeSecurityDatabase(t, r)
	r.writeObject("base/a.fbk", "older")
	out, ok := r.run(script)
	if !ok || !strings.Contains(out, "Uploaded the backup") {
		t.Fatalf("script failed:\n%s", out)
	}
	want := []string{"base/a.fbk", "base/b.fbk", "base/security3.fbk"}
	if got := r.objects(); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("objects = %v, want %v", got, want)
	}
	if data, _ := os.ReadFile(r.object("base/a.fbk")); !strings.Contains(string(data), "-backup "+r.path(path.Join(primaryDataMountPath, "a.fdb"))+" stdout") {
		t.Errorf("base/a.fbk = %q, want a's new local backup", data)
	}
	if calls := r.calls(); !strings.Contains(calls, "--metadata Firebird-Version=3.0.14") {
		t.Errorf("calls don't record the version upgraded from:\n%s", calls)
	}

	// Not best effort: the objects are the only copy left.
	for _, env := range []string{"STUB_FAIL_MB=1", "STUB_FAIL_CP=1", "STUB_GBAK_FAIL=1"} {
		failed := newS3ScriptRun(t)
		writeSecurityDatabase(t, failed)
		if out, ok := failed.run(script, env); ok {
			t.Errorf("%s: script succeeded:\n%s", env, out)
		}
		for _, key := range failed.objects() {
			if !strings.HasSuffix(key, s3PartialSuffix) {
				continue
			}
			t.Errorf("%s: partial object %s left behind", env, key)
		}
	}

	// Deleted before the Firebird pod ever started: no security database
	// to back up, and nothing in status.databases either.
	instance.Status.Databases = nil
	r = newS3ScriptRun(t)
	out, ok = r.run(streamingBaseBackupScript(instance, s3, testVersion))
	if !ok || !strings.Contains(out, "No security database") {
		t.Fatalf("without a security database, script failed or didn't say so:\n%s", out)
	}
	if got := r.objects(); len(got) != 0 {
		t.Errorf("without a security database, objects = %v, want none", got)
	}
}

// writeSecurityDatabase creates an empty testVersion security database
// file on r's primary volume.
func writeSecurityDatabase(t *testing.T, r *s3ScriptRun) {
	t.Helper()
	writeTestFile(t, path.Join(r.path(primaryDataMountPath), securityDatabaseFileNameForVersion(testVersion)), "")
}
