package com.fraudguard.controller;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;

import javax.servlet.http.HttpServletRequest;
import java.util.Enumeration;

@RestController
@RequestMapping("/api/generator")
public class GeneratorProxyController {

    @Value("${generator.url:http://localhost:8085}")
    private String generatorUrl;

    private final RestTemplate restTemplate = new RestTemplate();

    @GetMapping("/**")
    public ResponseEntity<?> proxyGet(HttpServletRequest request) {
        return proxyRequest(request, HttpMethod.GET, null);
    }

    @PostMapping("/**")
    public ResponseEntity<?> proxyPost(HttpServletRequest request, @RequestBody(required = false) String body) {
        return proxyRequest(request, HttpMethod.POST, body);
    }

    @PutMapping("/**")
    public ResponseEntity<?> proxyPut(HttpServletRequest request, @RequestBody(required = false) String body) {
        return proxyRequest(request, HttpMethod.PUT, body);
    }

    @DeleteMapping("/**")
    public ResponseEntity<?> proxyDelete(HttpServletRequest request) {
        return proxyRequest(request, HttpMethod.DELETE, null);
    }

    private ResponseEntity<?> proxyRequest(HttpServletRequest request, HttpMethod method, String body) {
        try {
            // Extract the path after /api/generator
            String path = request.getRequestURI().replaceFirst("/api/generator", "");
            String queryString = request.getQueryString();
            String targetUrl = generatorUrl + "/api" + path;
            
            if (queryString != null && !queryString.isEmpty()) {
                targetUrl += "?" + queryString;
            }

            // Copy headers
            HttpHeaders headers = new HttpHeaders();
            Enumeration<String> headerNames = request.getHeaderNames();
            while (headerNames.hasMoreElements()) {
                String headerName = headerNames.nextElement();
                // Skip host header to avoid conflicts
                if (!"host".equalsIgnoreCase(headerName)) {
                    headers.add(headerName, request.getHeader(headerName));
                }
            }

            HttpEntity<String> entity = new HttpEntity<>(body, headers);
            
            return restTemplate.exchange(targetUrl, method, entity, String.class);
            
        } catch (HttpClientErrorException | HttpServerErrorException e) {
            return ResponseEntity.status(e.getStatusCode()).body(e.getResponseBodyAsString());
        } catch (Exception e) {
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body("{\"error\": \"Failed to proxy request: " + e.getMessage() + "\"}");
        }
    }
}
