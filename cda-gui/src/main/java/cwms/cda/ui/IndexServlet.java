package cwms.cda.ui;


import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.regex.Pattern;

import jakarta.servlet.ServletConfig;
import jakarta.servlet.ServletException;
import jakarta.servlet.annotation.WebServlet;
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

@WebServlet(urlPatterns = {"","index.html"})
public class IndexServlet extends HttpServlet {
    /**
     * This allows reasonable flexbility in a local deployment while not allowing
     * completely arbitrary naming that might be able to cause problems for users.
     */
    private static final Pattern ACCPETABLE_PREFIX = Pattern.compile("^[A-Za-z0-9-]{0,16}$");
    private String indexTemplate;
    
    private final Map<String, String> renderedTemplates = new HashMap<>();

    @Override
    public void init(ServletConfig config) throws ServletException {
        try (var stream = config.getServletContext().getResourceAsStream("/index.html"))
        {
            indexTemplate = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }
        catch (IOException ex) {
            throw new ServletException("Unable to read index page.", ex);
        }
    }

    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse resp) throws ServletException, IOException {
        resp.setContentType("text/html");
        final var prefix = req.getHeader("X-Prefix");
    
        final String template = renderedTemplates.computeIfAbsent(prefix, thePrefix -> {
            if (thePrefix == null ) {
                return indexTemplate;
            } else if (ACCPETABLE_PREFIX.matcher(prefix).matches()) {
                return indexTemplate.replace("<base href=\"/\" />", "<base href=\"/" + prefix + "\" />");
            } else {
                return null;
            }
        });
        if (template == null) {
            resp.sendError(400, "Unable to process request");
        } else {
            resp.getWriter().write(template);
        }
    }
}
