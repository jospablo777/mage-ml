use mage::prelude::*;

/// What one unit of each currency is worth in USD.
fn rate_to_usd() -> Expr {
    when(col("currency").eq(lit("USD"))).then(lit(1.0))
        .when(col("currency").eq(lit("EUR"))).then(lit(1.08))
        .otherwise(lit(0.0019)) // CRC, Costa Rican colones
}

fn transform(orders: LazyFrame) -> Result<LazyFrame> {
    let completed = col("status").eq(lit("completed"));
    let amount_usd = (col("amount") * rate_to_usd()).alias("amount_usd");
    let kept = ["order_id", "customer_id", "ordered_at", "amount_usd"];
    Ok(orders
        .unique_stable(None, UniqueKeepStrategy::First)
        .filter(completed.and(col("amount").is_not_null()))
        .with_column(amount_usd)
        .select(kept.map(col)))
}

fn test_one_row_per_order(output: &DataFrame) -> Result<()> {
    let orders = output.column("order_id")?.n_unique()?;
    ensure!(orders == output.height(), "an order appears twice");
    Ok(())
}
