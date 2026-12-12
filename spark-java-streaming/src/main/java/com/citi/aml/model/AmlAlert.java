package com.citi.aml.model;

import java.io.Serializable;
import java.sql.Timestamp;

/**
 * Represents a real-time AML alert emitted to PostgreSQL and Kafka.
 */
public class AmlAlert implements Serializable {

    private static final long serialVersionUID = 1L;

    private String alertId;
    private String accountId;
    private String ruleId;
    private String severity;
    private double riskScore;
    private double totalAmount;
    private int txCount;
    private Timestamp windowStart;
    private Timestamp windowEnd;
    private String details;
    private String status;

    public AmlAlert() {
    }

    public AmlAlert(
            String alertId,
            String accountId,
            String ruleId,
            String severity,
            double riskScore,
            double totalAmount,
            int txCount,
            Timestamp windowStart,
            Timestamp windowEnd,
            String details,
            String status) {
        this.alertId = alertId;
        this.accountId = accountId;
        this.ruleId = ruleId;
        this.severity = severity;
        this.riskScore = riskScore;
        this.totalAmount = totalAmount;
        this.txCount = txCount;
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.details = details;
        this.status = status;
    }

    public String getAlertId() {
        return alertId;
    }

    public void setAlertId(String alertId) {
        this.alertId = alertId;
    }

    public String getAccountId() {
        return accountId;
    }

    public void setAccountId(String accountId) {
        this.accountId = accountId;
    }

    public String getRuleId() {
        return ruleId;
    }

    public void setRuleId(String ruleId) {
        this.ruleId = ruleId;
    }

    public String getSeverity() {
        return severity;
    }

    public void setSeverity(String severity) {
        this.severity = severity;
    }

    public double getRiskScore() {
        return riskScore;
    }

    public void setRiskScore(double riskScore) {
        this.riskScore = riskScore;
    }

    public double getTotalAmount() {
        return totalAmount;
    }

    public void setTotalAmount(double totalAmount) {
        this.totalAmount = totalAmount;
    }

    public int getTxCount() {
        return txCount;
    }

    public void setTxCount(int txCount) {
        this.txCount = txCount;
    }

    public Timestamp getWindowStart() {
        return windowStart;
    }

    public void setWindowStart(Timestamp windowStart) {
        this.windowStart = windowStart;
    }

    public Timestamp getWindowEnd() {
        return windowEnd;
    }

    public void setWindowEnd(Timestamp windowEnd) {
        this.windowEnd = windowEnd;
    }

    public String getDetails() {
        return details;
    }

    public void setDetails(String details) {
        this.details = details;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }
}
