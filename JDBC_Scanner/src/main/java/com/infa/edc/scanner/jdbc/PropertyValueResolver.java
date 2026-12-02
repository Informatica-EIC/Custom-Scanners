package com.infa.edc.scanner.jdbc;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Properties;
import java.util.TreeSet;
import java.util.function.Function;

/**
 * Resolves placeholders in property values, so secrets (for example a password)
 * do not have to be stored in the properties file.
 * <p>
 * Supported placeholders (they can be used anywhere in a value, more than once):
 * <ul>
 * <li><code>${env:NAME}</code> - the value of the environment variable NAME</li>
 * <li><code>${file:PATH}</code> - the content of the file PATH (utf-8, trailing
 * line breaks removed) e.g. a file with restricted permissions, or a docker /
 * kubernetes / systemd secret. Use forward slashes in PATH (a backslash in a
 * .properties file is an escape character)</li>
 * </ul>
 * Any other <code>${...}</code> text is left as it is.
 * <p>
 * Resolved values are never written to the console - only the name of the
 * property and the environment variable / file that was used. If a placeholder
 * can not be resolved an IllegalStateException is thrown (the message never
 * contains a value).
 */
public final class PropertyValueResolver {

    private static final String ENV_PREFIX = "${env:";
    private static final String FILE_PREFIX = "${file:";
    /** a secret file bigger than this is not read (guards against a wrong path) */
    private static final long MAX_FILE_BYTES = 64 * 1024;

    private PropertyValueResolver() {
    }

    /**
     * replace the placeholders in all values of the properties (in place)
     *
     * @param prop the properties loaded from the scanner properties file
     * @throws IllegalStateException if a placeholder can not be resolved
     */
    public static void resolve(Properties prop) {
        resolve(prop, true);
    }

    /**
     * @param prop the properties to resolve (in place)
     * @param log  true to print which property used which source (never the value)
     */
    public static void resolve(Properties prop, boolean log) {
        resolve(prop, log, System::getenv);
    }

    /** package visible - lets the environment be replaced in tests */
    static void resolve(Properties prop, boolean log, Function<String, String> env) {
        for (String name : new TreeSet<String>(prop.stringPropertyNames())) {
            String value = prop.getProperty(name);
            if (value == null || (!value.contains(ENV_PREFIX) && !value.contains(FILE_PREFIX))) {
                continue;
            }
            prop.setProperty(name, resolveValue(name, value, log, env));
        }
    }

    static String resolveValue(String property, String value, boolean log, Function<String, String> env) {
        StringBuilder out = new StringBuilder();
        int pos = 0;
        while (true) {
            int e = value.indexOf(ENV_PREFIX, pos);
            int f = value.indexOf(FILE_PREFIX, pos);
            int start = (e < 0) ? f : (f < 0 ? e : Math.min(e, f));
            if (start < 0) {
                out.append(value, pos, value.length());
                break;
            }
            boolean isEnv = value.startsWith(ENV_PREFIX, start);
            String prefix = isEnv ? ENV_PREFIX : FILE_PREFIX;
            int refStart = start + prefix.length();
            int end = value.indexOf('}', refStart);
            if (end < 0) {
                throw new IllegalStateException(
                        "property '" + property + "' has a '" + prefix + "' placeholder without a closing '}'");
            }
            String ref = value.substring(refStart, end);
            out.append(value, pos, start);

            if (isEnv) {
                if (!ref.matches("[A-Za-z_][A-Za-z0-9_]*")) {
                    throw new IllegalStateException("property '" + property
                            + "' has an invalid environment variable name in its ${env:...} placeholder");
                }
                String envValue = env.apply(ref);
                if (envValue == null) {
                    throw new IllegalStateException(
                            "property '" + property + "' refers to environment variable " + ref + ", which is not set");
                }
                out.append(envValue);
                if (log) {
                    System.out.println("\tproperty '" + property + "' resolved from environment variable " + ref);
                }
            } else {
                out.append(readSecretFile(property, ref));
                if (log) {
                    System.out.println("\tproperty '" + property + "' resolved from file " + ref);
                }
            }
            pos = end + 1;
        }
        return out.toString();
    }

    private static String readSecretFile(String property, String fileName) {
        if (fileName.isEmpty()) {
            throw new IllegalStateException("property '" + property + "' has an empty ${file:...} placeholder");
        }
        try {
            Path path = Paths.get(fileName);
            if (Files.size(path) > MAX_FILE_BYTES) {
                throw new IllegalStateException("property '" + property + "' refers to file " + fileName
                        + ", which is larger than " + MAX_FILE_BYTES + " bytes - is this the right file?");
            }
            String content = new String(Files.readAllBytes(path), StandardCharsets.UTF_8);
            // remove the line break(s) that editors / echo add at the end of the file
            int len = content.length();
            while (len > 0 && (content.charAt(len - 1) == '\n' || content.charAt(len - 1) == '\r')) {
                len--;
            }
            return content.substring(0, len);
        } catch (IOException | RuntimeException ex) {
            if (ex instanceof IllegalStateException) {
                throw (IllegalStateException) ex;
            }
            throw new IllegalStateException("property '" + property + "' refers to file " + fileName
                    + ", which could not be read (" + ex.getClass().getSimpleName() + ")");
        }
    }
}
