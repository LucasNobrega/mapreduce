package main

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// build compiles the package at path into a temporary directory and returns
// the binary's path.
func build(t *testing.T, path string) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), filepath.Base(filepath.Clean(path)))
	if path == "." {
		bin = filepath.Join(filepath.Dir(bin), "wordcount")
	}
	out, err := exec.Command("go", "build", "-o", bin, path).CombinedOutput()
	if err != nil {
		t.Fatalf("go build %s: %v\n%s", path, err, out)
	}
	return bin
}

// process is a started program whose stdout is read line by line and whose
// stderr is kept for failure messages.
type process struct {
	cmd    *exec.Cmd
	lines  chan string // stdout, one line at a time; closed at EOF
	stderr *lockedBuffer
	exited chan error  // receives Wait's result once
	result *waitResult // set once exited has been read
}

type waitResult struct{ err error }

// start runs bin with args, and kills it at cleanup if it is still running.
func start(t *testing.T, bin string, args ...string) *process {
	t.Helper()
	cmd := exec.Command(bin, args...)
	stdout, err := cmd.StdoutPipe()
	mustDo(t, err)
	p := &process{cmd: cmd, lines: make(chan string, 100), stderr: &lockedBuffer{}, exited: make(chan error, 1)}
	cmd.Stderr = p.stderr
	mustDo(t, cmd.Start())
	go p.readLines(stdout)
	go p.waitForExit()
	t.Cleanup(p.killIfRunning)
	return p
}

func (p *process) readLines(stdout io.Reader) {
	defer close(p.lines)
	lines := bufio.NewScanner(stdout)
	for lines.Scan() {
		p.lines <- lines.Text()
	}
}

func (p *process) waitForExit() {
	p.exited <- p.cmd.Wait()
}

// waitForLine returns the first stdout line that starts with prefix.
func (p *process) waitForLine(t *testing.T, prefix string) string {
	t.Helper()
	deadline := time.After(processTimeout)
	for {
		select {
		case line, ok := <-p.lines:
			if !ok {
				t.Fatalf("%s: stdout ended before a line starting with %q\nstderr:\n%s", p.name(), prefix, p.stderr)
			}
			if strings.HasPrefix(line, prefix) {
				return line
			}
		case <-deadline:
			t.Fatalf("%s: no line starting with %q within %v\nstderr:\n%s", p.name(), prefix, processTimeout, p.stderr)
		}
	}
}

// wait returns the process's exit error, waiting at most processTimeout.
func (p *process) wait() error {
	if p.result != nil {
		return p.result.err
	}
	select {
	case err := <-p.exited:
		p.result = &waitResult{err: err}
	case <-time.After(processTimeout):
		p.result = &waitResult{err: errStillRunning}
	}
	return p.result.err
}

func (p *process) mustSucceed(t *testing.T) {
	t.Helper()
	if err := p.wait(); err != nil {
		t.Fatalf("%s: %v\nstderr:\n%s", p.name(), err, p.stderr)
	}
}

// killIfRunning kills the process at cleanup. Killing one that has already
// exited only returns an error, which changes nothing here.
func (p *process) killIfRunning() {
	_ = p.cmd.Process.Kill()
}

func (p *process) name() string {
	return strings.Join(append([]string{filepath.Base(p.cmd.Path)}, p.cmd.Args[1:2]...), " ")
}

var errStillRunning = errors.New("still running after " + processTimeout.String())

// lockedBuffer is a bytes.Buffer that a process writes to while the test reads it.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func mustDo(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
