//go:build integration

package integration

import (
	"fmt"
	"os"
	"os/exec"
	"testing"
)

func TestMain(m *testing.M) {
	// 1. Setup Environment
	if err := setupEnvironment(); err != nil {
		fmt.Printf("FATAL SETUP ERROR: %v\n", err)
		os.Exit(1)
	}

	// 2. Run All Tests
	code := m.Run()

	// 3. Teardown Environment
	if err := teardownEnvironment(); err != nil {
		fmt.Printf("TEARDOWN ERROR: %v\n", err)
		// Teardown should ideally be best-effort
	}

	// Exit with the test result code
	os.Exit(code)
}

// setupEnvironment runs the docker-compose environment.
func setupEnvironment() error {
	fmt.Println("Starting Docker Compose environment...")

	// Command to run docker compose up -d
	cmd := exec.Command("docker-compose", "up", "-d")

	// Set the directory to where your docker-compose.yaml file is located
	cmd.Dir = "./" // Assuming the test is run from the directory containing docker-compose.yaml

	output, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("failed to run docker compose up: %w\nOutput:\n%s", err, output)
	}

	// Wait for the kafka-init container to finish creating topics.
	fmt.Println("Waiting for Kafka topics to be created...")
	waitCmd := exec.Command("bash", "-c", "docker-compose ps -q kafka-init | xargs docker wait")
	waitCmd.Dir = "./"
	if output, err := waitCmd.CombinedOutput(); err != nil {
		return fmt.Errorf("failed to wait for kafka-init: %w\nOutput:\n%s", err, output)
	}

	return nil
}

// teardownEnvironment stops and removes containers and volumes.
func teardownEnvironment() error {
	fmt.Println("Tearing down Docker Compose environment...")

	// Command to run docker compose down -v (removes volumes for a clean Kafka start next time)
	cmd := exec.Command("docker-compose", "down", "-v")

	// Use the same directory
	cmd.Dir = "./"

	output, err := cmd.CombinedOutput()
	if err != nil {
		// Log the error but don't fail the test, as resources should still be cleaned.
		fmt.Printf("WARNING: Failed to run docker compose down: %v\nOutput:\n%s\n", err, output)
	}
	return nil
}
