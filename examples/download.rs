use tungo_sdk::resources::ProposalsExportParams;
use tungo_sdk::types::GetCompanyProposalExportFormat;
use tungo_sdk::Tungo;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Tungo::from_env()?;
    let params = ProposalsExportParams::new().format(GetCompanyProposalExportFormat::Pdf);
    let file = client.proposals().export("pr_...", &params).await?;

    // The name is the server's suggestion: keep only its last component.
    let name = file
        .filename
        .as_deref()
        .and_then(|name| std::path::Path::new(name).file_name())
        .and_then(|name| name.to_str())
        .unwrap_or("proposal.pdf");
    std::fs::write(name, &file.content)?;
    println!(
        "{name}: {} bytes of {:?} (request {:?})",
        file.content.len(),
        file.content_type,
        file.request_id()
    );
    Ok(())
}
