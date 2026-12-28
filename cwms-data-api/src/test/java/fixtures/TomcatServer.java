package fixtures;

import java.io.File;

import javax.naming.InitialContext;
import javax.naming.NamingException;
import javax.sql.DataSource;

import org.apache.catalina.Container;
import org.apache.catalina.Engine;
import org.apache.catalina.Host;
import org.apache.catalina.LifecycleException;
import org.apache.catalina.Manager;
import org.apache.catalina.Pipeline;
import org.apache.catalina.connector.Connector;
import org.apache.catalina.core.StandardContext;
import org.apache.catalina.startup.ExpandWar;
import org.apache.catalina.startup.HostConfig;
import org.apache.catalina.startup.Tomcat;
import org.junit.platform.commons.PreconditionViolationException;

import com.google.common.flogger.FluentLogger;

import fixtures.tomcat.SingleSignOnWrapper;


/**
 * Tomcat server for ./gradle run and
 * Integration tests
 *
 * @Since 2021-11-05
 */
public class TomcatServer {
    private static final FluentLogger logger = FluentLogger.forEnclosingClass();
    private Tomcat tomcatInstance = null;
    private Manager sessionManager = null;
    private SingleSignOnWrapper ssoValve = new SingleSignOnWrapper();
    private DataSource dataSource = null;
    /**
     * Setups the baseline for tomcat to run.
     * @param baseDir set to the CATALINA_BASE directory the build has setup
     * @param cdaWar points to the actual WAR file to load
     * @param port Network port to listen on
     * @param contextName url prefix to use, can be "/","/cwms-data","/spk-data"
     *                    etc
     * @throws Exception any error that gets thrown
     */
    public TomcatServer(final String baseDir,
                        final String cdaWar,
                        final int port,
                        final String contextName
    ) throws Exception {
        System.setProperty("org.apache.tomcat.util.buf.UDecoder.ALLOW_ENCODED_SLASH", "true");
        tomcatInstance = new Tomcat();
        tomcatInstance.enableNaming();
        tomcatInstance.setBaseDir(baseDir);
        Host host = tomcatInstance.getHost();

        host.setAppBase("webapps");
        new File(tomcatInstance.getServer().getCatalinaBase(),"temp").mkdirs();
        new File(tomcatInstance.getServer().getCatalinaBase(),"webapps").mkdirs();
        tomcatInstance.setPort(port);
        Connector connector = tomcatInstance.getConnector();
        connector.setSecure(true);
        connector.setScheme("https");
        tomcatInstance.setSilent(false);

        Engine engine = tomcatInstance.getEngine();
        logger.atFinest().log("Got engine " + engine.getDefaultHost());

        host.addLifecycleListener(new HostConfig());
        Pipeline pipeline = host.getPipeline();
        pipeline.addValve(ssoValve);
        tomcatInstance.addContext("", null);

        File cda = new File(cdaWar);
        try {
            File existingCda = new File(tomcatInstance.getHost().getAppBaseFile().getAbsolutePath(),contextName);
            ExpandWar.delete(existingCda);
            ExpandWar.delete(new File(existingCda.getAbsolutePath()+".war"));
            ExpandWar.copy(cda, new File(tomcatInstance.getHost().getAppBaseFile(),contextName + ".war"));
        } catch( Exception ex) {
            throw new Exception("Unable to setup war",ex);
        }

    }

    public int getPort() {
        return tomcatInstance.getConnector().getLocalPort();
    }

    public Manager getTestSessionManager() {
        return this.sessionManager;
    }

    public SingleSignOnWrapper getSsoValve() {
        return this.ssoValve;
    }

    public DataSource getDataSource() {
        if (dataSource == null) {
            throw new PreconditionViolationException("Data Source is not available.");
        }
        return dataSource;
    }

    /**
     * Starts the instance of tomcat and returns when it's ready.
     * @throws LifecycleException any error in the startup sequence
     */
    public void start() throws LifecycleException {
        tomcatInstance.start();
        StandardContext ctx = (StandardContext)tomcatInstance.getHost().findChild("");
        this.sessionManager = ctx.getManager();
        if (logger.atFinest().isEnabled())
        {
            for (Container c: tomcatInstance.getHost().findChildren() ) {
                logger.atFinest().log("Container: " + c.getName()+"/"+c.getClass().getName());

                for (Container c2: c.findChildren()) {
                    logger.atFinest().log("--> Container: " + c2.getName());
                }
            }
        }
        ctx = (StandardContext)tomcatInstance.getHost().findChild("/cwms-data");
        try {
            this.dataSource = (DataSource)ctx.getNamingContextListener().getEnvContext().lookup("jdbc/CWMS3");
        } catch (NamingException ex) {
            throw new PreconditionViolationException("Could not lookup data source", ex);
        }
        logger.atInfo().log("Tomcat listening at http://localhost:" + tomcatInstance.getConnector().getPort());
    }

    /**
     * Used for the ./gradlew run command.
     * Unit tests only need to call start and move on.
     */
    public void await() {
        tomcatInstance.getServer().await();
    }

    /**
     * Stops the instance of tomcat, including destroying the JNDI context.
     * @throws LifecycleException any error in the stop sequence
     */
    public void stop() throws LifecycleException {
        tomcatInstance.stop();
        //tomcatJndi.tearDown();
    }

    /**
     * arg[0] - the CATALINA_BASE directory you've setup
     * arg[1] - full path to the war file generated by this build script
     * arg[2] - name to use for this instance. See constructor for guidance
     * @param args standard argument list
     */
    public static void main(String []args) {
        String baseDir = args[0];
        String cdaWar = args[1];
        String contextName = args[2];
        int port = Integer.parseInt(
                System.getProperty("CDA_LISTEN_PORT",
                    System.getProperty("RADAR_LISTEN_PORT","0").trim()
                    )
                );

        try {
            TomcatServer tomcat = new TomcatServer(baseDir, cdaWar, port, contextName);
            tomcat.start();
            tomcat.await();
        } catch (Exception e) {
            e.printStackTrace();
            System.exit(-1);
        }

    }
}
