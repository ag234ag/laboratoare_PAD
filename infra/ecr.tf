# Registre private pentru imaginile aplicației. Nodurile EKS au deja
# AmazonEC2ContainerRegistryReadOnly, deci pot descărca imaginile fără pull secrets.
resource "aws_ecr_repository" "app" {
  for_each = toset(["pad-api", "pad-sync"])

  name                 = each.key
  image_tag_mutability = "MUTABLE"
  force_delete         = true # permite terraform destroy chiar dacă există imagini

  image_scanning_configuration {
    scan_on_push = true
  }
}

# Păstrează doar ultimele 5 imagini, ca să nu crească costul de stocare.
resource "aws_ecr_lifecycle_policy" "app" {
  for_each   = aws_ecr_repository.app
  repository = each.value.name

  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "Keep last 5 images"
      selection = {
        tagStatus   = "any"
        countType   = "imageCountMoreThan"
        countNumber = 5
      }
      action = { type = "expire" }
    }]
  })
}
