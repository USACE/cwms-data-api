package cwms.cda.ui;


import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

import jakarta.servlet.ServletException;
import jakarta.servlet.annotation.WebServlet;
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

@WebServlet(urlPatterns = {"","index.html"})
public class IndexServlet extends HttpServlet {

    private String indexTemplate;
    private final Map<String, String> renderedTemplates = new HashMap<>();

    public IndexServlet() throws IOException {
        try (var stream = getClass().getClassLoader().getResourceAsStream("/index.html"))
        {
            indexTemplate = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse resp) throws ServletException, IOException {
        resp.setContentType("text/html");
        var prefix = req.getHeader("X-Prefix");
        resp.getWriter().write(renderedTemplates.computeIfAbsent(prefix, thePrefix -> {
            if (thePrefix == null) {
                return indexTemplate;
            } else {
                return indexTemplate.replace("<base href=\"/\" />", "<base href=\"/" + prefix + " \" />");
            }
        }));
    }    
}
