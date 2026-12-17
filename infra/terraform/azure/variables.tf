variable "subscription_id" {
  description = "ID de l'abonnement Azure (az account show --query id -o tsv)"
  type        = string
}

variable "storage_account_name" {
  description = "Nom du compte de stockage : 3 à 24 caractères, minuscules et chiffres uniquement, unique mondialement"
  type        = string
}

variable "location" {
  description = "Région Azure autorisée par ton abonnement"
  type        = string
  default     = "francecentral"
}
