package com.citi.aml.model;

import java.io.Serializable;

/**
 * Represents a parsed banking transaction event consumed from Kafka.
 */
public class TransactionEvent implements Serializable {

    private static final long serialVersionUID = 1L;

    private String transactionId;
    private String sourceAccountId;
    private String targetAccountId;
    private double amount;
    private String currency;
    private String channel;
    private String countryCode;
    private String eventTimestamp;
    private String patternLabel;

    public TransactionEvent() {
    }

    public TransactionEvent(
            String transactionId,
            String sourceAccountId,
            String targetAccountId,
            double amount,
            String currency,
            String channel,
            String countryCode,
            String eventTimestamp,
            String patternLabel) {
        this.transactionId = transactionId;
        this.sourceAccountId = sourceAccountId;
        this.targetAccountId = targetAccountId;
        this.amount = amount;
        this.currency = currency;
        this.channel = channel;
        this.countryCode = countryCode;
        this.eventTimestamp = eventTimestamp;
        this.patternLabel = patternLabel;
    }

    public String getTransactionId() {
        return transactionId;
    }

    public void setTransactionId(String transactionId) {
        this.transactionId = transactionId;
    }

    public String getSourceAccountId() {
        return sourceAccountId;
    }

    public void setSourceAccountId(String sourceAccountId) {
        this.sourceAccountId = sourceAccountId;
    }

    public String getTargetAccountId() {
        return targetAccountId;
    }

    public void setTargetAccountId(String targetAccountId) {
        this.targetAccountId = targetAccountId;
    }

    public double getAmount() {
        return amount;
    }

    public void setAmount(double amount) {
        this.amount = amount;
    }

    public String getCurrency() {
        return currency;
    }

    public void setCurrency(String currency) {
        this.currency = currency;
    }

    public String getChannel() {
        return channel;
    }

    public void setChannel(String channel) {
        this.channel = channel;
    }

    public String getCountryCode() {
        return countryCode;
    }

    public void setCountryCode(String countryCode) {
        this.countryCode = countryCode;
    }

    public String getEventTimestamp() {
        return eventTimestamp;
    }

    public void setEventTimestamp(String eventTimestamp) {
        this.eventTimestamp = eventTimestamp;
    }

    public String getPatternLabel() {
        return patternLabel;
    }

    public void setPatternLabel(String patternLabel) {
        this.patternLabel = patternLabel;
    }
}
