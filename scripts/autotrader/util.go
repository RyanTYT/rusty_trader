package main

import (
	"bytes"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
)

func runInherit(name string, args ...string) error {
	cmd := exec.Command(name, args...)
	cmd.Stdin = os.Stdin
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

func outputOf(name string, args ...string) (string, error) {
	var stdout bytes.Buffer
	cmd := exec.Command(name, args...)
	cmd.Stdout = &stdout
	cmd.Stderr = os.Stderr
	err := cmd.Run()
	return stdout.String(), err
}

func runQuiet(name string, args ...string) error {
	cmd := exec.Command(name, args...)
	cmd.Stdout = io.Discard
	cmd.Stderr = io.Discard
	return cmd.Run()
}

func fileExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}

func dirExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}

func freeDiskKB(path string) (int64, error) {
	out, err := outputOf("df", "-Pk", path)
	if err != nil {
		return 0, err
	}
	lines := splitLines(out)
	if len(lines) < 2 {
		return 0, fmt.Errorf("unexpected df output for %s", path)
	}
	fields := strings.Fields(lines[1])
	if len(fields) < 4 {
		return 0, fmt.Errorf("unexpected df output for %s", path)
	}
	return strconv.ParseInt(fields[3], 10, 64)
}

func readEnvValue(path, key string) string {
	data, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	for _, line := range strings.Split(string(data), "\n") {
		name, value, ok := strings.Cut(line, "=")
		if ok && name == key {
			return strings.Trim(value, "\r")
		}
	}
	return ""
}

func stripQuotes(value string) string {
	if len(value) >= 2 {
		if (value[0] == '"' && value[len(value)-1] == '"') || (value[0] == '\'' && value[len(value)-1] == '\'') {
			return value[1 : len(value)-1]
		}
	}
	return value
}

func shellQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", `'\''`) + "'"
}

func copyFile(src, dst string) error {
	info, err := os.Stat(src)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()

	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, info.Mode().Perm())
	if err != nil {
		return err
	}
	defer out.Close()

	_, err = io.Copy(out, in)
	return err
}

func copyTree(src, dst string) error {
	return filepath.WalkDir(src, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if entry.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		return copyFile(path, target)
	})
}

type Remote struct {
	Target string
	Key    string
}

func (r *Remote) sshArgs(command string) []string {
	return []string{
		"-i", r.Key,
		"-o", "BatchMode=yes",
		"-o", "ConnectTimeout=10",
		r.Target,
		command,
	}
}

func (r *Remote) Run(command string) error {
	cmd := exec.Command("ssh", r.sshArgs(command)...)
	cmd.Stdin = os.Stdin
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

func (r *Remote) Output(command string) (string, error) {
	var stdout bytes.Buffer
	cmd := exec.Command("ssh", r.sshArgs(command)...)
	cmd.Stdout = &stdout
	cmd.Stderr = os.Stderr
	err := cmd.Run()
	return stdout.String(), err
}

func (r *Remote) Test(command string) bool {
	cmd := exec.Command("ssh", r.sshArgs(command)...)
	cmd.Stdout = io.Discard
	cmd.Stderr = io.Discard
	return cmd.Run() == nil
}

func (r *Remote) RunQuiet(command string) bool {
	cmd := exec.Command("ssh", r.sshArgs(command)...)
	cmd.Stdout = io.Discard
	cmd.Stderr = io.Discard
	return cmd.Run() == nil
}

func (r *Remote) RsyncSSH() string {
	return fmt.Sprintf("ssh -i %s -o BatchMode=yes -o ConnectTimeout=10", r.Key)
}

func findSSHKey() (string, error) {
	if key := os.Getenv("SSH_KEY"); key != "" {
		if !fileExists(key) {
			return "", fmt.Errorf("SSH key not found: %s", key)
		}
		return key, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	for _, name := range []string{"autotrader_deploy", "autotrader-deploy"} {
		candidate := filepath.Join(home, ".ssh", name)
		if fileExists(candidate) {
			return candidate, nil
		}
	}
	return "", fmt.Errorf("SSH key not found. Set SSH_KEY or create ~/.ssh/autotrader_deploy.")
}

func confirm(prompt string) bool {
	tty, err := os.OpenFile("/dev/tty", os.O_RDWR, 0)
	if err != nil {
		fmt.Println("No TTY available; keeping old images. Use --yes/--prune-images to remove them.")
		return false
	}
	defer tty.Close()

	fmt.Fprint(tty, prompt)
	var answer string
	if _, err := fmt.Fscanln(tty, &answer); err != nil || strings.TrimSpace(answer) == "" {
		return true
	}
	switch strings.ToLower(strings.TrimSpace(answer)) {
	case "y", "yes":
		return true
	default:
		return false
	}
}
