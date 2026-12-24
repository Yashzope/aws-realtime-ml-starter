output "s3_bucket_name" {
  description = "Unique name of the created S3 data lake bucket"
  value       = aws_s3_bucket.data_lake.id
}

output "ec2_instance_profile_name" {
  description = "Instance profile name to attach to EC2 in DATA-102"
  value       = aws_iam_instance_profile.ec2_profile.name
}

output "vpc_id" {
  description = "ID of the order-risk VPC"
  value       = aws_vpc.main.id
}

output "ec2_instance_id" {
  description = "Instance ID for SSM Session Manager connection"
  value       = aws_instance.kafka_host.id
}

output "ec2_public_ip" {
  description = "Public IPv4 assigned to the EC2 instance"
  value       = aws_instance.kafka_host.public_ip
}