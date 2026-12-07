variable "cloud" {
  type    = string
  default = "AWS"
}

variable "region" {
  type    = string
  default = "us-east-1"
}

# The environment and cluster names must start with "bsnir-".
variable "name_prefix" {
  type    = string
  default = "bsnir-zoom-demo"

  validation {
    condition     = startswith(var.name_prefix, "bsnir-")
    error_message = "name_prefix must start with \"bsnir-\"."
  }
}

# Single source of truth for application.id; the prefix and group role bindings depend on it.
# It is also written into generated/streams.properties.
variable "streams_application_id" {
  type    = string
  default = "zoom-call-aggregator-v2"
}

# Bootstrap Cloud API key of the human running Terraform. No defaults on purpose.
variable "confluent_cloud_api_key" {
  type      = string
  sensitive = true
}

variable "confluent_cloud_api_secret" {
  type      = string
  sensitive = true
}
