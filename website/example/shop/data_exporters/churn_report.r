library(ggplot2)

#* @data_exporter
churn_report <- function(df_1, ...) {
  at_risk <- sum(df_1$risk == "high")

  ggplot(df_1, aes(recency_days, monetary_usd, color = risk)) +
    geom_point(alpha = 0.6, size = 1.4) +
    scale_y_log10(labels = scales::label_dollar()) +
    scale_color_manual(values = c(high = "#D9632E", low = "#7D55EC")) +
    labs(
      title = paste(at_risk, "customers may not come back"),
      x = "Days since the last order", y = "Spent so far"
    ) +
    theme_minimal()

  ggsave("output/churn_report.png", width = 7, height = 4, create.dir = TRUE)
  message("Wrote output/churn_report.png")
}
