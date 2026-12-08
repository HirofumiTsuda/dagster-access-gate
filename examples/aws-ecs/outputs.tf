output "url" {
  value = "https://${aws_lb.main.dns_name}/"
}

output "ecr_repository" {
  value = aws_ecr_repository.webserver.repository_url
}

output "ecr_gate_repository" {
  value = aws_ecr_repository.gate.repository_url
}
