package scripts

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestKillDemoCountsEachAnswerOnce runs the script against a server that always
// gives the same kind of answer; only that kind's column may count anything.
// A cached answer also says "complete":true, and was once counted as complete.
func TestKillDemoCountsEachAnswerOnce(t *testing.T) {
	for _, tool := range []string{"bash", "curl"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skip(tool, "not installed")
		}
	}
	answers := map[string]string{
		"complete": `{"hits":[],"complete":true,"covered":3,"total":3,"stale":false}`,
		"partial":  `{"hits":[],"complete":false,"covered":2,"total":3,"missing":[1],"stale":false}`,
		"cached":   `{"hits":[],"complete":true,"covered":3,"total":3,"stale":true,"age_ms":900}`,
		"shed":     `{"error":"overloaded","shed":true}`,
		"error":    `{"error":"too few shards"}`,
	}
	for kind, body := range answers {
		t.Run(kind, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				time.Sleep(100 * time.Millisecond) // keep the CPU free for timing tests in other packages
				io.WriteString(w, body)
			}))
			defer srv.Close()
			cmd := exec.Command("bash", "kill-demo.sh")
			// The kills come after the end, so nothing is killed.
			cmd.Env = append(os.Environ(), "URL="+srv.URL, "END_AT=2", "KILL1_AT=99", "KILL2_AT=99")
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("%v\n%s", err, out)
			}
			var columns []string
			sum := map[string]int{}
			for _, line := range strings.Split(string(out), "\n") {
				f := strings.Fields(line)
				switch {
				case len(f) > 1 && f[0] == "time":
					columns = f[1:]
				case columns != nil && len(f) == len(columns)+1:
					for i, name := range columns {
						n, err := strconv.Atoi(f[i+1])
						if err != nil {
							t.Fatalf("not a count: %q\n%s", f[i+1], out)
						}
						sum[name] += n
					}
				}
			}
			if sum[kind] == 0 {
				t.Errorf("no answer counted as %s\n%s", kind, out)
			}
			for name, n := range sum {
				if name != kind && n > 0 {
					t.Errorf("%d answers counted as %s, want only %s\n%s", n, name, kind, out)
				}
			}
		})
	}
}
