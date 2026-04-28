# Terraform — provisions ADLS Gen2, Databricks workspace, ADF, Key Vault.
# Backend (state) and provider creds are configured via environment.

terraform {
  required_version = ">= 1.6"
  required_providers {
    azurerm    = { source = "hashicorp/azurerm",    version = "~> 3.110" }
    databricks = { source = "databricks/databricks", version = "~> 1.49" }
  }
}

provider "azurerm" { features {} }

variable "project"     { default = "financial-risk-platform" }
variable "environment" { default = "dev" }
variable "location"    { default = "eastus" }

locals {
  prefix = "${var.project}-${var.environment}"
}

resource "azurerm_resource_group" "rg" {
  name     = local.prefix
  location = var.location
}

resource "azurerm_storage_account" "lake" {
  name                     = replace("${local.prefix}sa", "-", "")
  resource_group_name      = azurerm_resource_group.rg.name
  location                 = azurerm_resource_group.rg.location
  account_tier             = "Standard"
  account_replication_type = "ZRS"
  is_hns_enabled           = true
}

resource "azurerm_key_vault" "kv" {
  name                = "${local.prefix}-kv"
  location            = azurerm_resource_group.rg.location
  resource_group_name = azurerm_resource_group.rg.name
  sku_name            = "standard"
  tenant_id           = data.azurerm_client_config.current.tenant_id
}

data "azurerm_client_config" "current" {}

resource "azurerm_data_factory" "adf" {
  name                = "${local.prefix}-adf"
  resource_group_name = azurerm_resource_group.rg.name
  location            = azurerm_resource_group.rg.location
}

resource "azurerm_databricks_workspace" "dbx" {
  name                = "${local.prefix}-dbx"
  resource_group_name = azurerm_resource_group.rg.name
  location            = azurerm_resource_group.rg.location
  sku                 = "premium"
}
