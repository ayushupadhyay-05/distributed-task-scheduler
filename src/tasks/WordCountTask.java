package tasks;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Counts word frequencies in a text string (case-insensitive, sorted by frequency descending).
 */
public class WordCountTask {

    public static String execute(String text) {
        if (text == null) {
            throw new IllegalArgumentException("Text input cannot be null");
        }

        String normalized = text.toLowerCase(Locale.ROOT).trim();
        if (normalized.isEmpty()) {
            return "Total words: 0 | Unique words: 0 | Frequencies: {}";
        }

        String[] tokens = normalized.split("[^\\p{L}\\p{N}']+");
        Map<String, Integer> counts = new LinkedHashMap<>();
        int total = 0;
        for (String token : tokens) {
            String cleaned = token.replaceAll("^'+|'+$", "");
            if (!cleaned.isEmpty()) {
                counts.merge(cleaned, 1, Integer::sum);
                total++;
            }
        }

        List<Map.Entry<String, Integer>> sorted = new ArrayList<>(counts.entrySet());
        sorted.sort((a, b) -> {
            int cmp = Integer.compare(b.getValue(), a.getValue());
            return cmp != 0 ? cmp : a.getKey().compareTo(b.getKey());
        });

        StringBuilder sb = new StringBuilder();
        sb.append("Total words: ").append(total)
          .append(" | Unique words: ").append(sorted.size())
          .append(" | Frequencies: {");
        for (int i = 0; i < sorted.size(); i++) {
            if (i > 0) {
                sb.append(", ");
            }
            sb.append(sorted.get(i).getKey()).append('=').append(sorted.get(i).getValue());
        }
        sb.append('}');
        return sb.toString();
    }
}
