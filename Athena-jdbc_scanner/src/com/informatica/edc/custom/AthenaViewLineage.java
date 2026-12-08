package com.informatica.edc.custom;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.infa.sqlproto.LineageColumn;
import com.infa.sqlproto.LineageResult;
import com.infa.sqlproto.ParseOptions;
import com.infa.sqlproto.SqlLineageExtractor;

/**
 * lineage for athena views: parses the sql of each view (SHOW CREATE VIEW) and links the tables / views and columns it
 * selects from to the view and its columns. Everything is collected while the scanner runs (objects, columns, view sql)
 * and resolved at the end of a catalog - when the columns of all the scanned tables are known, so <code>select *</code>
 * and unqualified columns in joins can be resolved.
 *
 * links are only written between objects that were scanned (the identities must exist in the catalog).
 */
class AthenaViewLineage {

    /** DDL of a view: CREATE [OR REPLACE] VIEW <name> [(columns)] AS <select> */
    private static final Pattern CREATE_VIEW = Pattern.compile(
            "^\\s*create\\s+(?:or\\s+replace\\s+)?view\\s+(?:\"[^\"]*\"|[^\\s(\".]+)(?:\\.(?:\"[^\"]*\"|[^\\s(\".]+))*\\s*"
                    + "(?:\\([^)]*\\)\\s*)?(?:comment\\s+'[^']*'\\s*)?(?:security\\s+\\w+\\s*)?as\\s+(.*)$",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL);

    private static class View {
        final String schema;
        final String name;
        final String ddl;

        View(String schema, String name, String ddl) {
            this.schema = schema;
            this.name = name;
            this.ddl = ddl;
        }
    }

    private final String catalog;
    /** lower case catalog.schema.table -> identity of the table / view (catalog/schema/table) */
    private final Map<String, String> objectIds = new HashMap<String, String>();
    /** lower case catalog.schema.table -> columns: lower case name -> name as scanned (in column order) */
    private final Map<String, Map<String, String>> columns = new HashMap<String, Map<String, String>>();
    private final List<View> views = new ArrayList<View>();

    // statistics
    int viewsAnalyzed = 0;
    int viewsFailed = 0;
    int tableLinks = 0;
    int columnLinks = 0;
    int unresolvedSources = 0;

    AthenaViewLineage(String catalog) {
        this.catalog = catalog;
    }

    private String key(String schema, String table) {
        return (catalog + "." + schema + "." + table).toLowerCase(Locale.ROOT);
    }

    /** a scanned table or view */
    void addObject(String schema, String table) {
        String k = key(schema, table);
        objectIds.put(k, catalog + "/" + schema + "/" + table);
        columns.computeIfAbsent(k, x -> new LinkedHashMap<String, String>());
    }

    /** a scanned column of a table or view (in column order) */
    void addColumn(String schema, String table, String column) {
        columns.computeIfAbsent(key(schema, table), x -> new LinkedHashMap<String, String>())
                .put(column.toLowerCase(Locale.ROOT), column);
    }

    /** a scanned view, with its SHOW CREATE VIEW text */
    void addView(String schema, String name, String ddl) {
        views.add(new View(schema, name, ddl));
    }

    /** the select of a CREATE VIEW statement, or null if the text is not one */
    static String selectOf(String ddl) {
        if (ddl == null) {
            return null;
        }
        Matcher m = CREATE_VIEW.matcher(ddl);
        if (m.matches()) {
            return m.group(1).trim();
        }
        // some drivers return the select only
        String trimmed = ddl.trim();
        return trimmed.regionMatches(true, 0, "select", 0, 6) || trimmed.regionMatches(true, 0, "with", 0, 4) ? trimmed
                : null;
    }

    /**
     * parse all the views.
     *
     * @return the links: {association, from identity, to identity} - core.DataSetDataFlow for tables / views,
     *         core.DirectionalDataFlow for columns
     */
    List<String[]> analyze() {
        Set<String> seen = new LinkedHashSet<String>();
        List<String[]> links = new ArrayList<String[]>();

        for (View view : views) {
            String viewKey = key(view.schema, view.name);
            String viewId = objectIds.get(viewKey);
            String select = selectOf(view.ddl);
            if (select == null || viewId == null) {
                System.out.println("\tview lineage: " + view.schema + "." + view.name + " skipped - no create view sql");
                viewsFailed++;
                continue;
            }

            // athena (trino): [] is array access, not a quote; unqualified names belong to the schema of the view
            ParseOptions options = ParseOptions.ansi().withDefaults(catalog, view.schema);
            LineageResult result = new SqlLineageExtractor(options, table -> {
                Map<String, String> cols = columns.get(table.toLowerCase(Locale.ROOT));
                return cols == null ? null : new ArrayList<String>(cols.values());
            }).analyze(select);

            if (result.getColumns().isEmpty()) {
                System.out.println("\tview lineage: " + view.schema + "." + view.name + " - no lineage found: "
                        + (result.getWarnings().isEmpty() ? "no columns" : result.getWarnings().get(0)));
                viewsFailed++;
                continue;
            }
            viewsAnalyzed++;
            for (String warning : result.getWarnings()) {
                System.out.println("\tview lineage: " + view.schema + "." + view.name + " WARNING: " + warning);
            }

            // view -> the tables / views it selects from
            for (String table : result.getTables()) {
                String sourceId = objectIds.get(table.toLowerCase(Locale.ROOT));
                if (sourceId == null) {
                    System.out.println("\tview lineage: " + view.schema + "." + view.name + " - source " + table
                            + " was not scanned - no link");
                } else if (seen.add("T|" + sourceId + "|" + viewId)) {
                    links.add(new String[] { "core.DataSetDataFlow", sourceId, viewId });
                    tableLinks++;
                }
            }

            // columns
            Map<String, String> viewColumns = columns.get(viewKey);
            for (LineageColumn column : result.getColumns()) {
                String targetColumn = viewColumns == null ? null : viewColumns.get(column.getName().toLowerCase(Locale.ROOT));
                if (targetColumn == null) {
                    System.out.println("\tview lineage: " + view.schema + "." + view.name + " - column " + column.getName()
                            + " is not a column of the view - no link");
                    continue;
                }
                for (String source : column.getSources()) {
                    String sourceColumnId = columnId(source);
                    if (sourceColumnId == null) {
                        unresolvedSources++;
                        System.out.println("\tview lineage: " + view.schema + "." + view.name + "." + targetColumn
                                + " - source " + source + " cannot be linked (not a scanned column)");
                    } else if (seen.add("C|" + sourceColumnId + "|" + viewId + "/" + targetColumn)) {
                        links.add(new String[] { "core.DirectionalDataFlow", sourceColumnId,
                                viewId + "/" + targetColumn });
                        columnLinks++;
                    }
                }
            }
        }
        return links;
    }

    /**
     * identity of a source column given as catalog.schema.table.column - null when it was not scanned.
     * names can contain dots (a schema opensource.adobe, a column "da."): every dot is tried as the split between the table and
     * the column, from the right, until a scanned table has that column
     */
    private String columnId(String source) {
        for (int dot = source.lastIndexOf('.'); dot > 0; dot = source.lastIndexOf('.', dot - 1)) {
            String tableKey = source.substring(0, dot).toLowerCase(Locale.ROOT);
            String tableId = objectIds.get(tableKey);
            Map<String, String> cols = columns.get(tableKey);
            if (tableId == null || cols == null) {
                continue;
            }
            String column = cols.get(source.substring(dot + 1).toLowerCase(Locale.ROOT));
            if (column != null) {
                return tableId + "/" + column;
            }
        }
        return null;
    }
}
