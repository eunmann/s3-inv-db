package inventory

// DefaultRetention is how many runs of a configuration auto-load keeps
// loaded unless its Policy says otherwise.
const DefaultRetention uint32 = 2

// Policy is what auto-load does with one configuration's runs.
type Policy struct {
	AutoLoad bool
	// Keep is how many of the newest runs stay loaded.
	Keep uint32
}

// Policies are the server's settings, by configuration ID
// ("<source>/<name>"); a configuration without one gets Default. They
// don't change while the server runs.
type Policies struct {
	ByConfig map[string]Policy
	Default  Policy
}

// For returns the policy of a configuration.
func (p Policies) For(configID string) Policy {
	policy, ok := p.ByConfig[configID]
	if !ok {
		policy = p.Default
	}
	if policy.Keep == 0 {
		policy.Keep = p.Default.Keep
	}
	if policy.Keep == 0 {
		policy.Keep = DefaultRetention
	}

	return policy
}
