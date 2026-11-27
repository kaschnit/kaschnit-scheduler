# Project: K8s Scheduler Plugin

## Environment & Commands
- **Go Version:** See `go.mod` file.
- **Commands:** See `Makefile`. Use `make` to run commmands.

## Go Notes
- **Features:** Check documentation if you do not recognize a feature that you think shouldn't compile but does. For example, `x := new("hello")` is valid in go 1.26+. The function `wg.Go()` is a valid alternative to `wg.Add(1); wg.Done()` in go1.26+.