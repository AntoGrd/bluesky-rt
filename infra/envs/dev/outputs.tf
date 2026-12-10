output "kinesis_stream_name" {
  description = "Stream name to pass to the producer (KINESIS_STREAM_NAME), null when streaming is off."
  value       = var.streaming_enabled ? module.streaming[0].stream_name : null
}

output "streaming_enabled" {
  value = var.streaming_enabled
}
