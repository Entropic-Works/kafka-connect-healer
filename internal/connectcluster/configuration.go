// Package connectcluster owns Kafka Connect cluster configuration.
package connectcluster

type TLSConfiguration struct {
	HTTPS              bool `json:"https" yaml:"https"`
	InsecureSkipVerify bool `json:"insecureSkipVerify" yaml:"insecureSkipVerify"`
}

type AuthConfiguration struct {
	Enabled  bool   `json:"enabled" yaml:"enabled"`
	Username string `json:"username" yaml:"username"`
	Password string `json:"password,omitempty" yaml:"password,omitempty"`
}

type ExclusionsConfiguration struct {
	Names   []string `json:"names" yaml:"names"`
	Classes []string `json:"classes" yaml:"classes"`
}

// Configuration contains settings for one named cluster.
// The name is the key in the cluster configuration file.
type Configuration struct {
	Host       string                  `json:"host" yaml:"host"`
	Port       string                  `json:"port" yaml:"port"`
	DryRun     bool                    `json:"dryRun" yaml:"dryRun"`
	TLS        TLSConfiguration        `json:"tls" yaml:"tls"`
	AuthConfig AuthConfiguration       `json:"authConfig" yaml:"authConfig"`
	Exclusions ExclusionsConfiguration `json:"exclusions" yaml:"exclusions"`
}

// ConfigurationPatch covers settings the poller can apply between cycles.
type ConfigurationPatch struct {
	DryRun     *bool                   `json:"dryRun"`
	Exclusions ExclusionsConfiguration `json:"exclusions"`
}

// Apply merges supplied fields and validates the complete definition.
func (patch ConfigurationPatch) Apply(configuration Configuration) (Configuration, error) {
	if patch.DryRun != nil {
		configuration.DryRun = *patch.DryRun
	}
	if patch.Exclusions.Names != nil {
		configuration.Exclusions.Names = patch.Exclusions.Names
	}
	if patch.Exclusions.Classes != nil {
		configuration.Exclusions.Classes = patch.Exclusions.Classes
	}
	return configuration, ValidateConfiguration(configuration)
}

func DefaultConfiguration() Configuration {
	return Configuration{Host: "localhost", Port: "8083"}
}
