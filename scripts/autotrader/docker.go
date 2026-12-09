package main

import (
	"errors"
	"os"
	"os/exec"
	"sort"
)

type Docker struct {
	sudo bool
}

func detectDocker() (*Docker, error) {
	if exec.Command("docker", "info").Run() == nil {
		return &Docker{}, nil
	}
	if exec.Command("sudo", "-n", "docker", "info").Run() == nil {
		return &Docker{sudo: true}, nil
	}
	return nil, errors.New("Docker is not accessible (tried docker and sudo -n docker).")
}

func (d *Docker) command(extraEnv map[string]string, args ...string) *exec.Cmd {
	var name string
	var argv []string

	if d.sudo {
		name = "sudo"
		argv = append(argv, "-n", "env")
		for _, key := range sortedEnvKeys(extraEnv) {
			argv = append(argv, key+"="+extraEnv[key])
		}
		argv = append(argv, "docker")
	} else {
		name = "docker"
	}

	argv = append(argv, args...)
	cmd := exec.Command(name, argv...)
	if !d.sudo && len(extraEnv) > 0 {
		env := os.Environ()
		for _, key := range sortedEnvKeys(extraEnv) {
			env = append(env, key+"="+extraEnv[key])
		}
		cmd.Env = env
	}
	return cmd
}

func (d *Docker) run(extraEnv map[string]string, args ...string) error {
	cmd := d.command(extraEnv, args...)
	cmd.Stdin = os.Stdin
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

func (d *Docker) output(args ...string) (string, error) {
	out, err := d.command(nil, args...).Output()
	return string(out), err
}

func (d *Docker) Test(args ...string) bool {
	return d.command(nil, args...).Run() == nil
}

func (d *Docker) RemoveQuiet(image string) bool {
	cmd := d.command(nil, "image", "rm", image)
	cmd.Stdout = nil
	cmd.Stderr = nil
	return cmd.Run() == nil
}

func sortedEnvKeys(env map[string]string) []string {
	keys := make([]string, 0, len(env))
	for key := range env {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
