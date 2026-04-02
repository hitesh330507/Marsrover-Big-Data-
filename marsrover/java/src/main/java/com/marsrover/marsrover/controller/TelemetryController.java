package com.marsrover.marsrover.controller;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import jakarta.annotation.PostConstruct;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/telemetry")
public class TelemetryController {

    @Value("${clickhouse.host:localhost}")
    private String clickhouseHost;

    @Value("${clickhouse.port:8123}")
    private String clickhousePort;

    private String jdbcUrl;

    @PostConstruct
    public void init() {
        this.jdbcUrl = "jdbc:ch://" + clickhouseHost + ":" + clickhousePort;
    }

    private Connection getConnection() throws Exception {
        return DriverManager.getConnection(jdbcUrl, "default", "");
    }

    @GetMapping("/latest")
    public ResponseEntity<List<Map<String, Object>>> getLatestTelemetry(
            @RequestParam(defaultValue = "10") int limit) {
        
        List<Map<String, Object>> results = new ArrayList<>();
        // Note: Assumes a table 'rover_telemetry' exists in ClickHouse
        String query = "SELECT * FROM rover_telemetry ORDER BY timestamp DESC LIMIT ?";

        try (Connection conn = getConnection();
             PreparedStatement pstmt = conn.prepareStatement(query)) {
            
            pstmt.setInt(1, limit);
            try (ResultSet rs = pstmt.executeQuery()) {
                while (rs.next()) {
                    Map<String, Object> row = new HashMap<>();
                    row.put("event_id", rs.getString("event_id"));
                    row.put("rover_id", rs.getString("rover_id"));
                    row.put("timestamp", rs.getString("timestamp"));
                    row.put("temperature", rs.getDouble("temperature"));
                    row.put("speed", rs.getDouble("speed"));
                    row.put("battery_level", rs.getDouble("battery_level"));
                    results.add(row);
                }
            }
            return ResponseEntity.ok(results);
        } catch (Exception e) {
            // If table doesn't exist yet, return empty list gracefully for demo purposes
            return ResponseEntity.ok(new ArrayList<>());
        }
    }

    @GetMapping("/alerts")
    public ResponseEntity<List<Map<String, Object>>> getAlerts(
            @RequestParam(defaultValue = "10") int limit) {

        List<Map<String, Object>> results = new ArrayList<>();
        String query = "SELECT * FROM rover_alerts ORDER BY timestamp DESC LIMIT ?";

        try (Connection conn = getConnection();
             PreparedStatement pstmt = conn.prepareStatement(query)) {

            pstmt.setInt(1, limit);
            try (ResultSet rs = pstmt.executeQuery()) {
                while (rs.next()) {
                    Map<String, Object> row = new HashMap<>();
                    row.put("alert_id", rs.getString("alert_id"));
                    row.put("rover_id", rs.getString("rover_id"));
                    row.put("alert_type", rs.getString("alert_type"));
                    row.put("recorded_temp", rs.getDouble("recorded_temp"));
                    row.put("timestamp", rs.getString("timestamp"));
                    results.add(row);
                }
            }
            return ResponseEntity.ok(results);
        } catch (Exception e) {
            return ResponseEntity.ok(new ArrayList<>());
        }
    }
}
