variable "region" {
  type    = string
  default = "ap-southeast-2"
}

variable "allowed_cidr" {
  type        = string
  description = "Who may reach the load balancer, e.g. \"203.0.113.7/32\" (your own address). No default on purpose."
}

variable "mode" {
  type        = string
  default     = "enforce"
  description = "enforce or audit-only"
}

# Two people, to see a refusal and an allowance. Use addresses that you can read: Cognito does not send mail here,
# the passwords are set by Terraform.
variable "viewer_email" { type = string }
variable "editor_email" { type = string }

variable "password" {
  type      = string
  sensitive = true
  # Cognito's default policy: 8+ characters, upper and lower case, a digit and a symbol.
}

variable "budget_email" {
  type        = string
  description = "Where the $5 budget alert goes."
}
