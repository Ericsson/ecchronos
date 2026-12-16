/*
 * Copyright 2024 Telefonaktiebolaget LM Ericsson
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.ericsson.bss.cassandra.ecchronos.application.spring;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.metadata.Node;
import com.ericsson.bss.cassandra.ecchronos.application.ReflectionUtils;
import com.ericsson.bss.cassandra.ecchronos.application.JmxCertificateWatcher;
import com.ericsson.bss.cassandra.ecchronos.application.config.repair.Interval;
import com.ericsson.bss.cassandra.ecchronos.application.config.security.JmxTLSConfig;
import com.ericsson.bss.cassandra.ecchronos.application.config.security.ReloadingCertificateHandler;
import com.ericsson.bss.cassandra.ecchronos.application.providers.AgentJmxConnectionProvider;
import com.ericsson.bss.cassandra.ecchronos.connection.DistributedJmxConnectionProvider;
import com.ericsson.bss.cassandra.ecchronos.core.impl.jmx.JolokiaNotificationController;
import com.ericsson.bss.cassandra.ecchronos.utils.annotations.VisibleForTesting;
import com.ericsson.bss.cassandra.ecchronos.core.impl.metadata.NodeResolverImpl;
import com.ericsson.bss.cassandra.ecchronos.core.impl.repair.state.ReplicationStateImpl;
import com.ericsson.bss.cassandra.ecchronos.core.metadata.NodeResolver;
import com.ericsson.bss.cassandra.ecchronos.core.state.ReplicationState;
import com.ericsson.bss.cassandra.ecchronos.data.iptranslator.IpTranslator;
import com.ericsson.bss.cassandra.ecchronos.data.repairhistory.RepairHistoryService;
import com.ericsson.bss.cassandra.ecchronos.data.sync.EccNodesSync;

import com.ericsson.bss.cassandra.ecchronos.fm.RepairFaultReporter;
import com.ericsson.bss.cassandra.ecchronos.utils.exceptions.ConfigurationException;
import com.ericsson.bss.cassandra.ecchronos.utils.exceptions.EcChronosException;
import com.ericsson.bss.cassandra.ecchronos.utils.enums.sync.NodeStatus;
import java.net.InetAddress;
import java.io.IOException;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;

import com.ericsson.bss.cassandra.ecchronos.application.config.Config;
import com.ericsson.bss.cassandra.ecchronos.application.config.ConfigRefresher;
import com.ericsson.bss.cassandra.ecchronos.application.config.ConfigurationHelper;
import com.ericsson.bss.cassandra.ecchronos.application.config.security.Security;
import com.ericsson.bss.cassandra.ecchronos.application.config.security.TLSConfig;
import com.ericsson.bss.cassandra.ecchronos.application.providers.AgentNativeConnectionProvider;
import com.ericsson.bss.cassandra.ecchronos.connection.CertificateHandler;
import com.ericsson.bss.cassandra.ecchronos.connection.DistributedNativeConnectionProvider;
import com.ericsson.bss.cassandra.ecchronos.core.impl.repair.DefaultRepairConfigurationProvider;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.tomcat.servlet.TomcatServletWebServerFactory;
import org.springframework.boot.web.server.servlet.ConfigurableServletWebServerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.format.FormatterRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;
import org.springframework.boot.convert.ApplicationConversionService;

/**
 * The {@code BeanConfigurator} class is responsible for configuring and managing beans within a Spring application
 * context, particularly related to Cassandra connections and security configurations. It also provides support for
 * refreshing security settings dynamically based on configuration file changes.
 */
@Configuration
public class BeanConfigurator
{
    private static final Logger LOG = LoggerFactory.getLogger(BeanConfigurator.class);

    private static final String CONFIGURATION_FILE = "ecc.yml";
    private static final String SECURITY_FILE = "security.yml";

    private final AtomicReference<Security.CqlSecurity> cqlSecurity = new AtomicReference<>();
    private final AtomicReference<Security.JmxSecurity> jmxSecurity = new AtomicReference<>();
    private final ConfigRefresher configRefresher;
    private final String ecChronosID;

    /**
     * Constructs a new {@code BeanConfigurator} and initializes the configuration and security settings. If the
     * application is configured to use a specific path, the configuration refresher is initialized to watch for changes
     * in security settings.
     *
     * @throws ConfigurationException
     *         if there is an error loading the configuration files.
     * @throws UnknownHostException
     *         if the local host name cannot be determined.
     */
    public BeanConfigurator() throws ConfigurationException, UnknownHostException
    {
        Security security = getSecurityConfig();
        LOG.info("Security configuration loaded:\n{}", security);
        if (ConfigurationHelper.DEFAULT_INSTANCE.usePath())
        {
            configRefresher = new ConfigRefresher(ConfigurationHelper.DEFAULT_INSTANCE.getConfigPath());
            configRefresher.watch(ConfigurationHelper.DEFAULT_INSTANCE.configFile(SECURITY_FILE).toPath(),
                    () -> refreshSecurityConfig(cqlSecurity::set, jmxSecurity::set));
        }
        else
        {
            configRefresher = null;
        }
        cqlSecurity.set(security.getCqlSecurity());
        jmxSecurity.set(security.getJmxSecurity());
        ecChronosID = getConfiguration().getConnectionConfig().getCqlConnection().getInstanceName();
    }

    /** Releases resources held by this instance. */
    public final void close()
    {
        if (configRefresher != null)
        {
            configRefresher.close();
        }
    }

    /**
     * Provides a {@link Config} bean that represents the application configuration.
     *
     * @return the {@link Config} object.
     * @throws ConfigurationException
     *         if there is an error loading the configuration.
     */
    @Bean
    public Config config() throws ConfigurationException
    {
        Config config = getConfiguration();
        LOG.info("Application configuration loaded:\n{}", config);
        return config;
    }

    /**
     * Provides a {@link WebMvcConfigurer} bean to configure formatters and converters for the Spring MVC framework.
     *
     * @return a {@link WebMvcConfigurer} object.
     */
    @Bean
    public WebMvcConfigurer conversionConfigurer() //Add application converters to web so springboot can convert in REST
    {
        return new WebMvcConfigurer()
        {
            @Override
            public void addFormatters(final FormatterRegistry registry)
            {
                ApplicationConversionService.configure(registry);
            }
        };
    }

    /**
     * Provides a {@link DefaultRepairConfigurationProvider} bean.
     *
     * @return a {@link DefaultRepairConfigurationProvider} object.
     */
    @Bean
    public DefaultRepairConfigurationProvider defaultRepairConfigurationProvider()
    {
        return new DefaultRepairConfigurationProvider();
    }

    /**
     * Provides a {@link IpTranslator} bean.
     *
     * @return a {@link IpTranslator} object.
     */
    @Bean
    public IpTranslator ipTranslator()
    {
        return new IpTranslator();
    }

    /**
     * Configures the embedded web server factory with the host and port specified in the application configuration.
     *
     * @param config
     *         the {@link Config} object containing the server configuration.
     * @return a configured {@link ConfigurableServletWebServerFactory}.
     * @throws UnknownHostException
     *         if the specified host cannot be resolved.
     */
    @Bean
    public ConfigurableServletWebServerFactory webServerFactory(final Config config) throws UnknownHostException
    {
        TomcatServletWebServerFactory factory = new TomcatServletWebServerFactory();
        factory.setAddress(InetAddress.getByName(config.getRestServer().getHost()));
        factory.setPort(config.getRestServer().getPort());
        return factory;
    }

    /**
     * Returns the repair fault reporter.
     * @param config the configuration
     * @return the repair fault reporter
     * @throws ConfigurationException if the configuration is invalid
     */
    @Bean
    public RepairFaultReporter repairFaultReporter(final Config config) throws ConfigurationException
    {
        return ReflectionUtils.construct(config.getRepairConfig().getAlarm().getFaultReporterClass());
    }

    /**
     * Provides a {@link DistributedNativeConnectionProvider} bean to manage Cassandra native connections.
     *
     * @param config
     *         the {@link Config} object containing the Cassandra connection configuration.
     * @param defaultRepairConfigurationProvider
     *         the {@link DefaultRepairConfigurationProvider} for default repair configuration.
     * @param ipTranslator
     *         the {@link IpTranslator} used for IP address translation.
     * @return a {@link DistributedNativeConnectionProvider} instance.
     */
    @Bean
    public DistributedNativeConnectionProvider distributedNativeConnectionProvider(
            final Config config,
            final DefaultRepairConfigurationProvider defaultRepairConfigurationProvider,
            final IpTranslator ipTranslator
    )
    {
        return getDistributedNativeConnection(config, cqlSecurity::get, defaultRepairConfigurationProvider, ipTranslator);
    }

    /**
     * Provides an {@link EccNodesSync} bean for synchronizing nodes in an ecChronos environment.
     *
     * @param distributedNativeConnectionProvider
     *         the provider for Cassandra native connections.
     * @return an {@link EccNodesSync} instance.
     * @throws UnknownHostException
     *         if the local host name cannot be determined.
     * @throws EcChronosException
     *         if there is an error during node synchronization.
     * @throws ConfigurationException
     *         if there is an error during node synchronization.
     */
    @Bean
    public EccNodesSync eccNodesSync(
            final DistributedNativeConnectionProvider distributedNativeConnectionProvider
    ) throws UnknownHostException, EcChronosException, ConfigurationException
    {
        return getEccNodesSync(distributedNativeConnectionProvider);
    }

    /**
     * Provides a {@link DistributedJmxConnectionProvider} bean for managing JMX connections to Cassandra nodes.
     *
     * @param config
     *         the {@link Config} object containing the JMX connection configuration.
     * @param distributedNativeConnectionProvider
     *         the provider for Cassandra native connections.
     * @param eccNodesSync
     *         the {@link EccNodesSync} instance for node synchronization.
     * @param ipTranslator
     *         the {@link IpTranslator} used for IP address translation.
     * @return a {@link DistributedJmxConnectionProvider} instance.
     * @throws IOException
     *         if there is an error creating the JMX connection provider.
     */
    @Bean
    public DistributedJmxConnectionProvider distributedJmxConnectionProvider(
            final Config config,
            final DistributedNativeConnectionProvider distributedNativeConnectionProvider,
            final EccNodesSync eccNodesSync,
            final IpTranslator ipTranslator
    ) throws IOException
    {
        return getDistributedJmxConnection(
                config, jmxSecurity::get, distributedNativeConnectionProvider, eccNodesSync, ipTranslator);
    }

    /**
     * Provides a {@link JmxCertificateWatcher} bean that proactively invalidates the managed JMX connectors when the
     * JMX client-certificate files change on disk, so the next JMX call rebuilds the connector with the rotated
     * certificate instead of failing the first handshake. Only created when JMX TLS is enabled and PEM certificates
     * are configured (keystore-based TLS and plaintext need no watcher). See issue #1961.
     *
     * @param config                the application configuration (watch interval).
     * @param jmxConnectionProvider the JMX connection provider whose connectors are invalidated on a change.
     * @return a started {@link JmxCertificateWatcher}, or {@code null} when JMX certificate watching is not applicable.
     */
    @Bean(destroyMethod = "close")
    public JmxCertificateWatcher jmxCertificateWatcher(
            final Config config,
            final DistributedJmxConnectionProvider jmxConnectionProvider)
    {
        JmxTLSConfig jmxTlsConfig = jmxSecurity.get().getJmxTlsConfig();
        if (jmxTlsConfig == null || !jmxTlsConfig.isEnabled() || !jmxTlsConfig.isCertificateConfigured())
        {
            LOG.debug("JMX certificate watcher not started (JMX TLS disabled or not using PEM certificates)");
            return null;
        }

        List<String> paths = new ArrayList<>();
        jmxTlsConfig.getCertificatePath().ifPresent(paths::add);
        jmxTlsConfig.getCertificatePrivateKeyPath().ifPresent(paths::add);
        jmxTlsConfig.getTrustCertificatePath().ifPresent(paths::add);

        int interval = config.getConnectionConfig().getJmxConnection().getCertificateWatchIntervalInSeconds();
        JmxCertificateWatcher watcher = new JmxCertificateWatcher(paths, interval);
        watcher.addRefreshListener(() -> invalidateAllJmxConnectors(jmxConnectionProvider));
        return watcher;
    }

    private static void invalidateAllJmxConnectors(final DistributedJmxConnectionProvider jmxConnectionProvider)
    {
        for (UUID nodeID : jmxConnectionProvider.getJmxConnections().keySet())
        {
            try
            {
                // Closing the connector forces the next lazy getJmxConnector(nodeID) to rebuild it with the current
                // certificate. Reconnection stays lazy, so there is no concurrency hazard with in-flight JMX calls.
                jmxConnectionProvider.close(nodeID);
                LOG.info("Invalidated JMX connection for node {} after certificate change", nodeID);
            }
            catch (IOException e)
            {
                LOG.warn("Failed to invalidate JMX connection for node {} after certificate change", nodeID, e);
            }
        }
    }

    /**
     * Provides a {@link JolokiaNotificationController} bean for managing Jolokia JMX notifications.
     * This bean is only created when the Jolokia condition is met.
     *
     * @param config
     *         the {@link Config} object containing the Jolokia configuration.
     * @param nativeConnectionProvider
     *         the provider for Cassandra native connections.
     * @param ipTranslator
     *         the {@link IpTranslator} used for IP address translation.
     * @param eccNodesSync
     *         the {@link EccNodesSync} used to track and synchronize node state.
     * @return a {@link JolokiaNotificationController} instance.
     */
    @Bean
    @Conditional(JolokiaCondition.class)
    public JolokiaNotificationController jolokiaNotificationController(
        final Config config,
        final DistributedNativeConnectionProvider nativeConnectionProvider,
        final IpTranslator ipTranslator,
        final EccNodesSync eccNodesSync
    )
    {
        LOG.info("Creating JolokiaNotificationController");
        return getJolokiaNotificationController(config, nativeConnectionProvider, jmxSecurity::get, ipTranslator,
                eccNodesSync);
    }

    private JolokiaNotificationController getJolokiaNotificationController(
        final Config config,
        final DistributedNativeConnectionProvider nativeConnectionProvider,
        final Supplier<Security.JmxSecurity> securitySupplier,
        final IpTranslator ipTranslator,
        final EccNodesSync eccNodesSync
    )
    {
        Supplier<TLSConfig> jmxTlsSupplier = () -> securitySupplier.get().getJmxTlsConfig();
        CertificateHandler certificateHandler = null;
        if (jmxTlsSupplier.get().isEnabled() && jmxTlsSupplier.get().isCertificateConfigured())
        {
            LOG.info("Creating Certificate handler for JMX with PEM certificates");
            certificateHandler = createCertificateHandler(jmxTlsSupplier);
        }
        return JolokiaNotificationController.newBuilder()
            .withNativeConnection(nativeConnectionProvider)
            .withJolokiaPort(config.getConnectionConfig().getJmxConnection().getJolokiaConfig().getPort())
            .withJolokiaPEM(config.getConnectionConfig().getJmxConnection().getJolokiaConfig().usePem())
            .withReverseDNSResolution(config.getConnectionConfig().getJmxConnection().getReseverseDNSResolution())
            .withRunDelay(config.getConnectionConfig().getJmxConnection().getRunDelay())
            .withIpTranslator(ipTranslator)
            .withCertificateHandler(certificateHandler)
            .withNodeUnavailableCallback(nodeID ->
            {
                Node node = nativeConnectionProvider.getNodes().get(nodeID);
                if (node != null)
                {
                    LOG.warn("Marking node {} as UNAVAILABLE after consecutive Jolokia notification failures",
                            nodeID);
                    eccNodesSync.updateNodeStatus(
                            NodeStatus.UNAVAILABLE,
                            node.getDatacenter(), nodeID);
                }
            })
            .build();
    }

    /**
     * Provides a {@link RetrySchedulerService} bean for handling retry scheduling of failed operations.
     *
     * @param config
     *         the {@link Config} object containing the scheduler configuration.
     * @param jmxConnectionProvider
     *         the provider for JMX connections.
     * @param eccNodesSync
     *         the {@link EccNodesSync} instance for node synchronization.
     * @param nativeConnectionProvider
     *         the provider for Cassandra native connections.
     * @return a {@link RetrySchedulerService} instance.
     */
    @Bean
    public RetrySchedulerService retrySchedulerService(final Config config,
                                                       final DistributedJmxConnectionProvider jmxConnectionProvider,
                                                       final EccNodesSync eccNodesSync,
                                                       final DistributedNativeConnectionProvider nativeConnectionProvider)
    {
        return new RetrySchedulerService(eccNodesSync, config, jmxConnectionProvider, nativeConnectionProvider);
    }

    /**
     * Provides a {@link NodeSyncHeartbeatService} bean that periodically renews this instance's
     * rows in the nodes_sync table with a TTL, enabling self-healing of stale entries.
     *
     * @param config the {@link Config} object containing the heartbeat configuration.
     * @param eccNodesSync the {@link EccNodesSync} instance for node synchronization.
     * @param nativeConnectionProvider the provider used to check current topology membership.
     * @return a {@link NodeSyncHeartbeatService} instance.
     */
    @Bean
    public NodeSyncHeartbeatService nodeSyncHeartbeatService(final Config config,
                                                             final EccNodesSync eccNodesSync,
                                                             final DistributedNativeConnectionProvider nativeConnectionProvider)
    {
        return new NodeSyncHeartbeatService(config, eccNodesSync, nativeConnectionProvider);
    }

    /**
     * Provides a {@link ReloadSchedulerService} bean for handling scheduled reload of repair configurations.
     *
     * @param config
     *         the {@link Config} object containing the scheduler configuration.
     * @param nativeConnectionProvider
     *         the provider for Cassandra native connections.
     * @param defaultRepairConfigurationProvider
     *         the {@link DefaultRepairConfigurationProvider} for default repair configuration.
     * @return a {@link ReloadSchedulerService} instance.
     */
    @Bean
    public ReloadSchedulerService reloadSchedulerService(
        final Config config,
        final DistributedNativeConnectionProvider nativeConnectionProvider,
        final DefaultRepairConfigurationProvider defaultRepairConfigurationProvider)
    {
        return new ReloadSchedulerService(config, nativeConnectionProvider, defaultRepairConfigurationProvider);
    }

    /**
     * Returns the node resolver.
     * @param distributedNativeConnectionProvider the distributed native connection provider
     * @return the node resolver
     */
    @Bean
    public NodeResolver nodeResolver(final DistributedNativeConnectionProvider distributedNativeConnectionProvider)
    {
        CqlSession session = distributedNativeConnectionProvider.getCqlSession();
        return new NodeResolverImpl(session);
    }

    /**
     * Provides a {@link ReplicationState} bean that tracks the replication state of the cluster.
     *
     * @param distributedNativeConnectionProvider
     *         the provider for Cassandra native connections.
     * @param nodeResolver
     *         the {@link NodeResolver} for resolving cluster nodes.
     * @return a {@link ReplicationState} instance.
     */
    @Bean
    public ReplicationState replicationState(
            final DistributedNativeConnectionProvider distributedNativeConnectionProvider,
            final NodeResolver nodeResolver)
    {
        CqlSession session = distributedNativeConnectionProvider.getCqlSession();
        return new ReplicationStateImpl(nodeResolver, session);
    }

    /**
     * Returns the repair history service.
     * @param distributedNativeConnectionProvider the distributed native connection provider
     * @param nodeResolver the node resolver
     * @param replicationState the replication state
     * @param config the configuration
     * @return the repair history service
     */
    @Bean
    public RepairHistoryService repairHistoryService(
            final DistributedNativeConnectionProvider distributedNativeConnectionProvider,
            final NodeResolver nodeResolver,
            final ReplicationState replicationState,
            final Config config
    )
    {
        return getRepairHistoryService(distributedNativeConnectionProvider, nodeResolver, replicationState, config);
    }

    private Security getSecurityConfig() throws ConfigurationException
    {
        return ConfigurationHelper.DEFAULT_INSTANCE.getConfiguration(SECURITY_FILE, Security.class);
    }

    private Config getConfiguration() throws ConfigurationException
    {
        return ConfigurationHelper.DEFAULT_INSTANCE.getConfiguration(CONFIGURATION_FILE, Config.class);
    }

    private DistributedNativeConnectionProvider getDistributedNativeConnection(
            final Config config,
            final Supplier<Security.CqlSecurity> securitySupplier,
            final DefaultRepairConfigurationProvider defaultRepairConfigurationProvider,
            final IpTranslator ipTranslator)
    {
        Supplier<TLSConfig> tlsSupplier = () -> securitySupplier.get().getCqlTlsConfig();
        CertificateHandler certificateHandler = createCertificateHandler(tlsSupplier);
        return new AgentNativeConnectionProvider(
                config,
                securitySupplier,
                certificateHandler,
                defaultRepairConfigurationProvider,
                ipTranslator);
    }

    private DistributedJmxConnectionProvider getDistributedJmxConnection(
            final Config config,
            final Supplier<Security.JmxSecurity> securitySupplier,
            final DistributedNativeConnectionProvider distributedNativeConnectionProvider,
            final EccNodesSync eccNodesSync,
            final IpTranslator ipTranslator) throws IOException
    {
        return new AgentJmxConnectionProvider(
                config, securitySupplier, distributedNativeConnectionProvider, eccNodesSync, ipTranslator);
    }

    private void refreshSecurityConfig(
            final Consumer<Security.CqlSecurity> cqlSetter,
            final Consumer<Security.JmxSecurity> jmxSetter
    )
    {
        try
        {
            Security security = getSecurityConfig();
            cqlSetter.accept(security.getCqlSecurity());
            jmxSetter.accept(security.getJmxSecurity());
        }
        catch (ConfigurationException e)
        {
            LOG.warn("Unable to refresh security config");
        }
    }

    /**
    /**
     * Creates a certificate handler for TLS configuration.
     * @param tlsSupplier the TLS configuration supplier
     * @return the certificate handler
     */
    private static CertificateHandler createCertificateHandler(
            final Supplier<TLSConfig> tlsSupplier
    )
    {
        return new ReloadingCertificateHandler(tlsSupplier);
    }

    /**
     * Creates and initializes the EccNodesSync instance for node synchronization.
     * @param distributedNativeConnectionProvider the distributed native connection provider
     * @return the EccNodesSync instance
     * @throws UnknownHostException if the local host name cannot be determined
     * @throws EcChronosException if there is an error during node synchronization
     * @throws ConfigurationException if there is an error loading configuration
     */
    private EccNodesSync getEccNodesSync(
            final DistributedNativeConnectionProvider distributedNativeConnectionProvider
    ) throws UnknownHostException, EcChronosException, ConfigurationException
    {
        Interval connectionDelay = config().getConnectionConfig().getCqlConnection().getConnectionDelay();
        long heartbeatIntervalInMs = config().getConnectionConfig().getCqlConnection()
                .getNodesSyncHeartbeat().getIntervalInMs();
        // A row is considered stale once it has not been refreshed for 2 heartbeat intervals.
        // The row is still removed by its TTL (default 3x interval); staleness surfaces the
        // transition in the REST/CLI output before the row disappears.
        long staleThresholdInMs = heartbeatIntervalInMs * 2;
        EccNodesSync myEccNodesSync = EccNodesSync.newBuilder()
                .withNativeConnection(distributedNativeConnectionProvider)
                .withSession(distributedNativeConnectionProvider.getCqlSession())
                .withEcchronosID(ecChronosID)
                .withConnectionDelayValue(connectionDelay.getTime())
                .withConnectionDelayUnit(connectionDelay.getUnit())
                .withStaleThresholdInMs(staleThresholdInMs)
                .build();
        myEccNodesSync.acquireNodes();
        LOG.info("Nodes acquired with success");
        return myEccNodesSync;
    }

    /**
     * Creates the repair history service.
     * @param distributedNativeConnectionProvider the distributed native connection provider
     * @param nodeResolver the node resolver
     * @param replicationState the replication state
     * @param config the configuration
     * @return the repair history service
     */
    private RepairHistoryService getRepairHistoryService(
            final DistributedNativeConnectionProvider distributedNativeConnectionProvider,
            final NodeResolver nodeResolver,
            final ReplicationState replicationState,
            final Config config
    )
    {
        long repairHistoryLookBack = resolveRepairHistoryLookbackMs(config);
        return new RepairHistoryService(
                distributedNativeConnectionProvider.getCqlSession(),
                replicationState,
                nodeResolver,
                repairHistoryLookBack
        );
    }

    /**
     * Resolve the configured repair-history lookback in milliseconds. {@link Interval#getInterval(TimeUnit)} already
     * returns the duration in the requested unit, so it must not be converted again (a double conversion previously
     * produced an astronomically large, window-emptying value). See issue #1950.
     *
     * @param config the configuration.
     * @return the repair-history lookback in milliseconds.
     */
    @VisibleForTesting
    static long resolveRepairHistoryLookbackMs(final Config config)
    {
        return config.getRepairConfig().getRepairHistoryLookback().getInterval(TimeUnit.MILLISECONDS);
    }
}
