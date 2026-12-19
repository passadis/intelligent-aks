#requires -Version 7
<#
.SYNOPSIS
  azd postdown hook: `azd down` removed everything Terraform created. The bootstrap resources
  (Terraform state storage + App Insights) are kept so a later `azd up` reuses them; say how to remove them.
#>
$rg = $env:RS_RESOURCE_GROUP
if ($rg) {
  Write-Host "The bootstrap resource group $rg (Terraform state, App Insights) was kept."
  Write-Host "Remove it when you no longer need it: az group delete -n $rg"
}
Write-Host 'Key Vault is soft-deleted (7 days in dev); a new azd up with the same names recovers it.'
