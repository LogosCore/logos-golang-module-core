package lifecycle

import "sync"

// The link secret (docs: contracts/module-lifecycle, The link secret): core
// gives an instance a new secret in every module.register reply, and takes
// the instance's requests to its module endpoints (the sync call, connection
// sockets, the control link, a factory link) only with it, in
// protocol.HeaderLinkSecret. An instance id names a module; the secret, which
// only the process that registered over the broker has, proves it is that
// module. The Client keeps each instance's latest here, and the type SDKs'
// clients read it for every request (channel-core's sync, connection and
// link clients, factory-core's factory link).

var linkSecrets sync.Map // instance → string

// LinkSecret is the secret core gave instance in its latest registration;
// "" before the first (core refuses the request then, as it refuses one of
// an instance not registered yet, and the client tries again).
func LinkSecret(instance string) string {
	if v, ok := linkSecrets.Load(instance); ok {
		return v.(string)
	}
	return ""
}

// SetLinkSecret keeps secret as instance's: the Client does on every
// register reply. For a module that registers by other means, and for
// tests.
func SetLinkSecret(instance, secret string) {
	if secret == "" {
		linkSecrets.Delete(instance)
		return
	}
	linkSecrets.Store(instance, secret)
}
