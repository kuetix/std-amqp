package modules

import (
	di "github.com/kuetix/container"
	"github.com/kuetix/std-amqp/client"
	StdCoreModule "github.com/kuetix/std-core/modules"
)

func init() {
	di.Boot()
}

func Enable() {
	StdCoreModule.Enable()
}

// Shutdown closes every open AMQP connection; call it before the process exits.
func Shutdown() { client.Default.CloseAll() }
