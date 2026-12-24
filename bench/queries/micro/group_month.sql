SELECT date_trunc('month', d) AS month, count(*), sum(dec) FROM m GROUP BY date_trunc('month', d);
