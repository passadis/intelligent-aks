terraform {
  required_version = ">= 1.11.0" # write-only / ephemeral attributes

  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 5.16"
    }
  }
}
