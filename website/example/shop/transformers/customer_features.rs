use mage::prelude::*;

/// July 1, 2025, as days since January 1, 1970.
const TODAY: i32 = 20_270;

fn transform(orders: LazyFrame) -> Result<LazyFrame> {
    Ok(orders
        .group_by([col("customer_id")])
        .agg([
            col("ordered_at").dt().date().max().cast(DataType::Int32).alias("last_order_day"),
            len().alias("frequency"),
            col("amount_usd").sum().alias("monetary_usd"),
        ])
        .with_column((lit(TODAY) - col("last_order_day")).alias("recency_days"))
        .select([col("customer_id"), col("recency_days"), col("frequency"), col("monetary_usd")])
        .sort(["customer_id"], Default::default()))
}
