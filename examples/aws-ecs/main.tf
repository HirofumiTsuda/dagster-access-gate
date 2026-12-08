data "aws_vpc" "default" {
  default = true
}

data "aws_subnets" "default" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }
  filter {
    name   = "default-for-az"
    values = ["true"]
  }
}

resource "random_id" "suffix" {
  byte_length = 3
}

# ---- Webserver image (push it before the service starts; see README.md) -------------------------------------------

resource "aws_ecr_repository" "webserver" {
  name         = "dagster-access-gate-webserver"
  force_delete = true
}

# The gate image is built from this repository: the alb source is newer than the published 0.1.0 image.
resource "aws_ecr_repository" "gate" {
  name         = "dagster-access-gate"
  force_delete = true
}

# ---- Load balancer, with a self-signed certificate (no domain needed; the browser will warn) ----------------------

resource "aws_security_group" "alb" {
  name_prefix = "gate-alb-"
  vpc_id      = data.aws_vpc.default.id
  ingress {
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = [var.allowed_cidr]
  }
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_lb" "main" {
  name               = "gate-${random_id.suffix.hex}"
  load_balancer_type = "application"
  subnets            = data.aws_subnets.default.ids
  security_groups    = [aws_security_group.alb.id]
}

resource "tls_private_key" "cert" {
  algorithm = "RSA"
  rsa_bits  = 2048
}

resource "tls_self_signed_cert" "cert" {
  private_key_pem       = tls_private_key.cert.private_key_pem
  validity_period_hours = 72
  allowed_uses          = ["key_encipherment", "digital_signature", "server_auth"]
  dns_names             = [aws_lb.main.dns_name]
  subject {
    common_name = aws_lb.main.dns_name
  }
}

resource "aws_acm_certificate" "main" {
  private_key      = tls_private_key.cert.private_key_pem
  certificate_body = tls_self_signed_cert.cert.cert_pem
}

# ---- Cognito: one user pool, two users --------------------------------------------------------------------------

resource "aws_cognito_user_pool" "main" {
  name                     = "dagster-access-gate-${random_id.suffix.hex}"
  username_attributes      = ["email"]
  auto_verified_attributes = ["email"]
  admin_create_user_config {
    allow_admin_create_user_only = true
  }
}

resource "aws_cognito_user_pool_domain" "main" {
  domain       = "gate-${random_id.suffix.hex}"
  user_pool_id = aws_cognito_user_pool.main.id
}

resource "aws_cognito_user_pool_client" "alb" {
  name                                 = "alb"
  user_pool_id                         = aws_cognito_user_pool.main.id
  generate_secret                      = true
  allowed_oauth_flows_user_pool_client = true
  allowed_oauth_flows                  = ["code"]
  allowed_oauth_scopes                 = ["openid", "email"]
  supported_identity_providers         = ["COGNITO"]
  callback_urls                        = ["https://${aws_lb.main.dns_name}/oauth2/idpresponse"]
}

resource "aws_cognito_user" "people" {
  for_each = { viewer = var.viewer_email, editor = var.editor_email }

  user_pool_id = aws_cognito_user_pool.main.id
  username     = each.value
  password     = var.password
  attributes = {
    email          = each.value
    email_verified = "true"
  }
  message_action = "SUPPRESS"
}

# ---- Listener: log in with Cognito, then forward to the gate ----------------------------------------------------

resource "aws_lb_target_group" "gate" {
  name_prefix = "gate-"
  port        = 8080
  protocol    = "HTTP"
  target_type = "ip"
  vpc_id      = data.aws_vpc.default.id
  health_check {
    path    = "/health"
    matcher = "200"
  }
  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_lb_listener" "https" {
  load_balancer_arn = aws_lb.main.arn
  port              = 443
  protocol          = "HTTPS"
  ssl_policy        = "ELBSecurityPolicy-TLS13-1-2-2021-06"
  certificate_arn   = aws_acm_certificate.main.arn

  default_action {
    type  = "authenticate-cognito"
    order = 1
    authenticate_cognito {
      user_pool_arn       = aws_cognito_user_pool.main.arn
      user_pool_client_id = aws_cognito_user_pool_client.alb.id
      user_pool_domain    = aws_cognito_user_pool_domain.main.domain
      scope               = "openid email"
    }
  }
  default_action {
    type             = "forward"
    order            = 2
    target_group_arn = aws_lb_target_group.gate.arn
  }
}

# ---- ECS: one task, two containers on one network (localhost is shared in awsvpc) --------------------------------

resource "aws_ecs_cluster" "main" {
  name = "dagster-access-gate"
}

resource "aws_cloudwatch_log_group" "main" {
  name              = "/dagster-access-gate"
  retention_in_days = 1
}

resource "aws_security_group" "task" {
  name_prefix = "gate-task-"
  vpc_id      = data.aws_vpc.default.id
  # The target accepts the load balancer only.
  ingress {
    from_port       = 8080
    to_port         = 8080
    protocol        = "tcp"
    security_groups = [aws_security_group.alb.id]
  }
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

data "aws_iam_policy_document" "ecs_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "execution" {
  name_prefix        = "gate-exec-"
  assume_role_policy = data.aws_iam_policy_document.ecs_assume.json
}

resource "aws_iam_role_policy_attachment" "execution" {
  role       = aws_iam_role.execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

resource "aws_ecs_task_definition" "main" {
  family                   = "dagster-access-gate"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 512
  memory                   = 1024
  execution_role_arn       = aws_iam_role.execution.arn
  runtime_platform {
    cpu_architecture        = "X86_64"
    operating_system_family = "LINUX"
  }

  container_definitions = jsonencode([
    {
      name         = "gate"
      image        = "${aws_ecr_repository.gate.repository_url}:main"
      essential    = true
      portMappings = [{ containerPort = 8080 }]
      environment = [
        { name = "DAGSTER_ACCESS_GATE_UPSTREAM", value = "http://127.0.0.1:3000" },
        { name = "DAGSTER_ACCESS_GATE_IDENTITY", value = "alb" },
        { name = "DAGSTER_ACCESS_GATE_ALB_ARN", value = aws_lb.main.arn },
        { name = "DAGSTER_ACCESS_GATE_MODE", value = var.mode },
        # The groups of Cognito's UserInfo are not forwarded by the ALB, so roles go by email here.
        { name = "DAGSTER_ACCESS_GATE_ROLES_USERS", value = "${var.viewer_email}=VIEWER,${var.editor_email}=EDITOR" },
      ]
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = aws_cloudwatch_log_group.main.name
          awslogs-region        = var.region
          awslogs-stream-prefix = "gate"
        }
      }
    },
    {
      name      = "webserver"
      image     = "${aws_ecr_repository.webserver.repository_url}:latest"
      essential = true
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = aws_cloudwatch_log_group.main.name
          awslogs-region        = var.region
          awslogs-stream-prefix = "webserver"
        }
      }
    },
  ])
}

resource "aws_ecs_service" "main" {
  name            = "gate"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.main.arn
  desired_count   = 1
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = data.aws_subnets.default.ids
    security_groups  = [aws_security_group.task.id]
    assign_public_ip = true # no NAT gateway: it would cost more than the rest
  }
  load_balancer {
    target_group_arn = aws_lb_target_group.gate.arn
    container_name   = "gate"
    container_port   = 8080
  }
  depends_on = [aws_lb_listener.https]
}

# ---- A $5 alert, next to the spend limit of the project -----------------------------------------------------------

resource "aws_budgets_budget" "alert" {
  name         = "dagster-access-gate-check"
  budget_type  = "COST"
  limit_amount = "5"
  limit_unit   = "USD"
  time_unit    = "MONTHLY"
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 80
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.budget_email]
  }
}
