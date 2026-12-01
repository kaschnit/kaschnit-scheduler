package main

import (
	"os"

	"github.com/kaschnit/qsched/internal/plugins/quotaawarepreempt"
	"github.com/kaschnit/qsched/internal/plugins/workloadordersort"
	"k8s.io/component-base/cli"
	"k8s.io/kubernetes/cmd/kube-scheduler/app"
)

func main() {
	command := app.NewSchedulerCommand(
		quotaawarepreempt.WithPlugin(),
		workloadordersort.WithPlugin(),
	)
	exitStatus := cli.Run(command)
	os.Exit(exitStatus)
}
