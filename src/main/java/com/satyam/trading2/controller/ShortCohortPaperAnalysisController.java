package com.satyam.trading2.controller;

import com.satyam.trading2.service.ShortCohortPaperAnalysisService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/** Read-only analytics endpoint; this controller cannot place broker orders. */
@RestController
@RequestMapping("/api/momentum/short-paper")
@RequiredArgsConstructor
public class ShortCohortPaperAnalysisController {
    private final ShortCohortPaperAnalysisService paperAnalysis;

    @GetMapping("/analytics")
    public Map<String, Object> getAnalytics() {
        return paperAnalysis.getAnalytics();
    }
}
