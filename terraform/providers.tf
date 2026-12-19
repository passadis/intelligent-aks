terraform {
  required_version = ">= 1.11.0"

  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 5.16"
    }
    azuread = {
      source  = "hashicorp/azuread"
      version = "~> 3.4"
    }
  }

  # Remote state in the storage account created by bootstrap/bootstrap-state.ps1 (Entra ID auth only,
  # shared keys are disabled on the account). The account is per deployment, so it is passed at init:
  #   azd:      provider.conf.json, filled from the azd environment (preprovision hook)
  #   CI/local: terraform init -backend-config=<backend.hcl>, a file with
  #               resource_group_name = "rg-<project>-shared"   storage_account_name = "<account>"
  #               container_name = "tfstate"                    key = "<project>-<env>.tfstate"
  backend "azurerm" {
    use_azuread_auth = true
  }
}

provider "azurerm" {
  subscription_id     = var.subscription_id
  storage_use_azuread = true

  features {
    key_vault {
      purge_soft_delete_on_destroy    = false
      recover_soft_deleted_key_vaults = true
    }
    resource_group {
      prevent_deletion_if_contains_resources = true
    }
  }
}

# Entra ID: ops portal app registration (approvals sign-in). Same tenant as the subscription.
provider "azuread" {}
