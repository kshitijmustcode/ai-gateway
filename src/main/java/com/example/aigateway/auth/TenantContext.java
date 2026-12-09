package com.example.aigateway.auth;

public record TenantContext(String tenantId, int rpmLimit, int tpmLimit) {

    public static final String REQUEST_ATTRIBUTE = "gateway.authenticatedTenant";
}
