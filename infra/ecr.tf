resource "aws_ecr_repository" "images" {
  for_each = toset(["bento", "datagen", "flink", "streamling"])

  name         = "${var.project_name}/${each.value}"
  force_delete = true

  tags = {
    Name = "${var.project_name}-${each.value}"
  }
}
