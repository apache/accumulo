/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.accumulo.manager;

import static org.apache.accumulo.core.iteratorsImpl.IteratorConfigUtil.checkIteratorPriorityConflicts;
import static org.apache.accumulo.manager.ManagerClientServiceHandler.getNamespaceIdFromTableId;
import static org.apache.accumulo.manager.ManagerClientServiceHandler.mustBeOnline;

import java.util.ArrayList;
import java.util.Collection;
import java.util.ConcurrentModificationException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentSkipListSet;

import org.apache.accumulo.core.client.AccumuloException;
import org.apache.accumulo.core.client.AccumuloSecurityException;
import org.apache.accumulo.core.client.admin.TabletAvailability;
import org.apache.accumulo.core.clientImpl.TabletMergeabilityUtil;
import org.apache.accumulo.core.clientImpl.thrift.SecurityErrorCode;
import org.apache.accumulo.core.clientImpl.thrift.TInfo;
import org.apache.accumulo.core.clientImpl.thrift.TVersionedProperties;
import org.apache.accumulo.core.clientImpl.thrift.TableOperation;
import org.apache.accumulo.core.clientImpl.thrift.TableOperationExceptionType;
import org.apache.accumulo.core.clientImpl.thrift.ThriftConcurrentModificationException;
import org.apache.accumulo.core.clientImpl.thrift.ThriftNotActiveServiceException;
import org.apache.accumulo.core.clientImpl.thrift.ThriftSecurityException;
import org.apache.accumulo.core.clientImpl.thrift.ThriftTableOperationException;
import org.apache.accumulo.core.conf.Property;
import org.apache.accumulo.core.data.NamespaceId;
import org.apache.accumulo.core.data.ResourceGroupId;
import org.apache.accumulo.core.data.TableId;
import org.apache.accumulo.core.dataImpl.KeyExtent;
import org.apache.accumulo.core.dataImpl.thrift.TKeyExtent;
import org.apache.accumulo.core.manager.thrift.AssistantManagerService;
import org.apache.accumulo.core.manager.thrift.TTabletMergeability;
import org.apache.accumulo.core.manager.thrift.ThriftPropertyException;
import org.apache.accumulo.core.metadata.schema.Ample;
import org.apache.accumulo.core.metadata.schema.TabletMergeabilityMetadata;
import org.apache.accumulo.core.metadata.schema.TabletMetadata;
import org.apache.accumulo.core.securityImpl.thrift.TCredentials;
import org.apache.accumulo.core.util.time.SteadyTime;
import org.apache.accumulo.server.ServerContext;
import org.apache.accumulo.server.client.ClientServiceHandler;
import org.apache.accumulo.server.conf.store.NamespacePropKey;
import org.apache.accumulo.server.conf.store.ResourceGroupPropKey;
import org.apache.accumulo.server.conf.store.TablePropKey;
import org.apache.accumulo.server.security.AuditedSecurityOperation;
import org.apache.accumulo.server.util.PropUtil;
import org.apache.accumulo.server.util.SystemPropUtil;
import org.apache.thrift.TException;
import org.apache.zookeeper.KeeperException;
import org.slf4j.Logger;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;

public class AssistantManagerServiceHandler implements AssistantManagerService.Iface {

  private static final Logger log = Manager.log;
  private final ServerContext context;
  private final AuditedSecurityOperation security;
  private final EventPublisher events;

  public AssistantManagerServiceHandler(ServerContext context, EventPublisher events) {
    this.context = context;
    this.security = context.getSecurityOperation();
    this.events = events;
  }

  @Override
  public void removeTableProperty(TInfo info, TCredentials credentials, String tableName,
      String property)
      throws ThriftSecurityException, ThriftTableOperationException, ThriftPropertyException {
    alterTableProperty(credentials, tableName, property, null, TableOperation.REMOVE_PROPERTY);
  }

  @Override
  public void setTableProperty(TInfo info, TCredentials credentials, String tableName,
      String property, String value)
      throws ThriftSecurityException, ThriftTableOperationException, ThriftPropertyException {
    alterTableProperty(credentials, tableName, property, value, TableOperation.SET_PROPERTY);
  }

  @Override
  public void modifyTableProperties(TInfo tinfo, TCredentials credentials, String tableName,
      TVersionedProperties properties)
      throws ThriftSecurityException, ThriftTableOperationException,
      ThriftConcurrentModificationException, ThriftPropertyException {
    final TableId tableId =
        ClientServiceHandler.checkTableId(context, tableName, TableOperation.SET_PROPERTY);
    NamespaceId namespaceId =
        getNamespaceIdFromTableId(context, TableOperation.SET_PROPERTY, tableId);
    if (!security.canAlterTable(credentials, tableId, namespaceId)) {
      throw new ThriftSecurityException(credentials.getPrincipal(),
          SecurityErrorCode.PERMISSION_DENIED);
    }

    try {
      checkIteratorPriorityConflicts("table:" + tableName + " tableId:" + tableId,
          properties.getProperties(), context.getNamespaceConfiguration(namespaceId)
              .getAllPropertiesWithPrefix(Property.TABLE_ITERATOR_PREFIX));
      PropUtil.replaceProperties(context, TablePropKey.of(tableId), properties.getVersion(),
          properties.getProperties());
    } catch (ConcurrentModificationException cme) {
      log.warn("Error modifying table properties, properties have changed", cme);
      throw new ThriftConcurrentModificationException(cme.getMessage());
    } catch (IllegalStateException ex) {
      log.warn("Error modifying table properties: tableId: {}", tableId.canonical());
      // race condition... table no longer exists? This call will throw an exception if the table
      // was deleted:
      ClientServiceHandler.checkTableId(context, tableName, TableOperation.SET_PROPERTY);
      throw new ThriftTableOperationException(tableId.canonical(), tableName,
          TableOperation.SET_PROPERTY, TableOperationExceptionType.OTHER,
          "Error modifying table properties: tableId: " + tableId.canonical());
    } catch (IllegalArgumentException iae) {
      throw new ThriftPropertyException("Modify properties", "failed", iae.getMessage());
    }

  }

  @Override
  public void removeSystemProperty(TInfo info, TCredentials c, String property)
      throws ThriftSecurityException {
    if (!security.canPerformSystemActions(c)) {
      throw new ThriftSecurityException(c.getPrincipal(), SecurityErrorCode.PERMISSION_DENIED);
    }

    try {
      SystemPropUtil.removeSystemProperty(context, property);
    } catch (Exception e) {
      Manager.log.error("Problem removing config property in zookeeper", e);
      throw new RuntimeException(e.getMessage());
    }
  }

  @Override
  public void setSystemProperty(TInfo info, TCredentials c, String property, String value)
      throws TException {
    if (!security.canPerformSystemActions(c)) {
      throw new ThriftSecurityException(c.getPrincipal(), SecurityErrorCode.PERMISSION_DENIED);
    }

    try {
      SystemPropUtil.setSystemProperty(context, property, value);
    } catch (IllegalArgumentException iae) {
      Manager.log.error("Problem setting invalid property", iae);
      throw new ThriftPropertyException(property, value,
          "Property is invalid. message: " + iae.getMessage());
    } catch (Exception e) {
      Manager.log.error("Problem setting config property in zookeeper", e);
      throw new TException(e.getMessage());
    }
  }

  @Override
  public void modifySystemProperties(TInfo info, TCredentials c, TVersionedProperties properties)
      throws TException {
    if (!security.canPerformSystemActions(c)) {
      throw new ThriftSecurityException(c.getPrincipal(), SecurityErrorCode.PERMISSION_DENIED);
    }

    try {
      SystemPropUtil.modifyProperties(context, properties.getVersion(), properties.getProperties());
    } catch (IllegalArgumentException iae) {
      Manager.log.error("Problem setting invalid property", iae);
      throw new ThriftPropertyException("Modify properties", "failed", iae.getMessage());
    } catch (ConcurrentModificationException cme) {
      log.warn("Error modifying system properties, properties have changed", cme);
      throw new ThriftConcurrentModificationException(cme.getMessage());
    } catch (Exception e) {
      Manager.log.error("Problem setting config property in zookeeper", e);
      throw new TException(e.getMessage());
    }
  }

  @Override
  public void createResourceGroupNode(TInfo tinfo, TCredentials c, String resourceGroup)
      throws ThriftSecurityException, ThriftNotActiveServiceException, TException {

    if (!security.canPerformSystemActions(c)) {
      throw new ThriftSecurityException(c.getPrincipal(), SecurityErrorCode.PERMISSION_DENIED);
    }

    try {
      Preconditions.checkArgument(resourceGroup != null && !resourceGroup.isBlank(),
          "Supplied resource group name is null or empty");
      final ResourceGroupId rgid = ResourceGroupId.of(resourceGroup);
      final ResourceGroupPropKey key = ResourceGroupPropKey.of(rgid);
      key.createZNode(context.getZooSession().asReaderWriter());
    } catch (KeeperException | InterruptedException e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      Manager.log.error("Problem creating resource group config node in zookeeper", e);
      throw new TException(e.getMessage());
    }

  }

  @Override
  public void removeResourceGroupNode(TInfo tinfo, TCredentials c, String resourceGroup)
      throws ThriftSecurityException, ThriftNotActiveServiceException, TException {

    if (!security.canPerformSystemActions(c)) {
      throw new ThriftSecurityException(c.getPrincipal(), SecurityErrorCode.PERMISSION_DENIED);
    }

    final ResourceGroupId rgid = ClientServiceHandler.checkResourceGroupId(context, resourceGroup);
    try {
      if (rgid.equals(ResourceGroupId.DEFAULT)) {
        throw new IllegalArgumentException(
            "Cannot remove default resource group configuration node");
      }
      final ResourceGroupPropKey key = ResourceGroupPropKey.of(rgid);
      key.removeZNode(context.getZooSession());
    } catch (Exception e) {
      Manager.log.error("Problem removing resource group config node in zookeeper", e);
      throw new TException(e.getMessage());
    }

  }

  @Override
  public void removeResourceGroupProperty(TInfo info, TCredentials c, String resourceGroup,
      String property) throws TException {
    if (!security.canPerformSystemActions(c)) {
      throw new ThriftSecurityException(c.getPrincipal(), SecurityErrorCode.PERMISSION_DENIED);
    }
    ResourceGroupId rgid = ClientServiceHandler.checkResourceGroupId(context, resourceGroup);
    try {
      PropUtil.removeProperties(context, ResourceGroupPropKey.of(rgid), List.of(property));
    } catch (Exception e) {
      Manager.log.error("Problem removing config property in zookeeper", e);
      throw new TException(e.getMessage());
    }
  }

  @Override
  public void setResourceGroupProperty(TInfo info, TCredentials c, String resourceGroup,
      String property, String value) throws TException {
    if (!security.canPerformSystemActions(c)) {
      throw new ThriftSecurityException(c.getPrincipal(), SecurityErrorCode.PERMISSION_DENIED);
    }

    final ResourceGroupId rgid = ClientServiceHandler.checkResourceGroupId(context, resourceGroup);
    try {
      PropUtil.setProperties(context, ResourceGroupPropKey.of(rgid), Map.of(property, value));
    } catch (IllegalArgumentException iae) {
      Manager.log.error("Problem setting invalid property", iae);
      throw new ThriftPropertyException(property, value,
          "Property is invalid. message: " + iae.getMessage());
    } catch (Exception e) {
      Manager.log.error("Problem setting config property in zookeeper", e);
      throw new TException(e.getMessage());
    }
  }

  @Override
  public void modifyResourceGroupProperties(TInfo info, TCredentials c, String resourceGroup,
      TVersionedProperties properties) throws TException {
    if (!security.canPerformSystemActions(c)) {
      throw new ThriftSecurityException(c.getPrincipal(), SecurityErrorCode.PERMISSION_DENIED);
    }
    ResourceGroupId rgid = ClientServiceHandler.checkResourceGroupId(context, resourceGroup);
    try {
      PropUtil.replaceProperties(context, ResourceGroupPropKey.of(rgid), properties.getVersion(),
          properties.getProperties());
    } catch (IllegalArgumentException iae) {
      Manager.log.error("Problem setting invalid property", iae);
      throw new ThriftPropertyException("Modify properties", "failed", iae.getMessage());
    } catch (ConcurrentModificationException cme) {
      log.warn("Error modifying resource group properties, properties have changed", cme);
      throw new ThriftConcurrentModificationException(cme.getMessage());
    } catch (Exception e) {
      Manager.log.error("Problem setting config property in zookeeper", e);
      throw new TException(e.getMessage());
    }
  }

  @Override
  public void setNamespaceProperty(TInfo tinfo, TCredentials credentials, String ns,
      String property, String value)
      throws ThriftSecurityException, ThriftTableOperationException, ThriftPropertyException {
    alterNamespaceProperty(credentials, ns, property, value, TableOperation.SET_PROPERTY);
  }

  @Override
  public void modifyNamespaceProperties(TInfo tinfo, TCredentials credentials, String ns,
      TVersionedProperties properties) throws TException {
    final NamespaceId namespaceId =
        ClientServiceHandler.checkNamespaceId(context, ns, TableOperation.SET_PROPERTY);
    if (!security.canAlterNamespace(credentials, namespaceId)) {
      throw new ThriftSecurityException(credentials.getPrincipal(),
          SecurityErrorCode.PERMISSION_DENIED);
    }

    try {
      checkIteratorPriorityConflicts("namespace:" + ns + " namespaceId:" + namespaceId,
          properties.getProperties(),
          context.getConfiguration().getAllPropertiesWithPrefix(Property.TABLE_ITERATOR_PREFIX));
      PropUtil.replaceProperties(context, NamespacePropKey.of(namespaceId), properties.getVersion(),
          properties.getProperties());
    } catch (ConcurrentModificationException cme) {
      log.warn("Error modifying namespace properties, properties have changed", cme);
      throw new ThriftConcurrentModificationException(cme.getMessage());
    } catch (IllegalStateException ex) {
      // race condition on delete... namespace no longer exists? An undelying ZooKeeper.NoNode
      // exception will be thrown an exception if the namespace was deleted:
      ClientServiceHandler.checkNamespaceId(context, ns, TableOperation.SET_PROPERTY);
      log.warn("Error modifying namespace properties", ex);
      throw new ThriftTableOperationException(namespaceId.canonical(), ns,
          TableOperation.SET_PROPERTY, TableOperationExceptionType.OTHER,
          "Error modifying namespace properties");
    } catch (IllegalArgumentException iae) {
      throw new ThriftPropertyException("Modify properties", "failed", iae.getMessage());
    }
  }

  @Override
  public void removeNamespaceProperty(TInfo tinfo, TCredentials credentials, String ns,
      String property)
      throws ThriftSecurityException, ThriftTableOperationException, ThriftPropertyException {
    alterNamespaceProperty(credentials, ns, property, null, TableOperation.REMOVE_PROPERTY);
  }

  private void alterNamespaceProperty(TCredentials c, String namespace, String property,
      String value, TableOperation op)
      throws ThriftSecurityException, ThriftTableOperationException, ThriftPropertyException {

    NamespaceId namespaceId = ClientServiceHandler.checkNamespaceId(context, namespace, op);

    if (!security.canAlterNamespace(c, namespaceId)) {
      throw new ThriftSecurityException(c.getPrincipal(), SecurityErrorCode.PERMISSION_DENIED);
    }

    try {
      if (value == null) {
        PropUtil.removeProperties(context, NamespacePropKey.of(namespaceId), List.of(property));
      } else {
        checkIteratorPriorityConflicts("namespace:" + namespace + " namespaceId:" + namespaceId,
            Map.of(property, value), context.getNamespaceConfiguration(namespaceId)
                .getAllPropertiesWithPrefix(Property.TABLE_ITERATOR_PREFIX));
        PropUtil.setProperties(context, NamespacePropKey.of(namespaceId), Map.of(property, value));
      }
    } catch (IllegalStateException ex) {
      // race condition on delete... namespace no longer exists? An undelying ZooKeeper.NoNode
      // exception will be thrown an exception if the namespace was deleted:
      ClientServiceHandler.checkNamespaceId(context, namespace, op);
      log.info("Error altering namespace property", ex);
      throw new ThriftTableOperationException(namespaceId.canonical(), namespace, op,
          TableOperationExceptionType.OTHER, "Problem altering namespace property");
    } catch (IllegalArgumentException iae) {
      throw new ThriftPropertyException(property, value, iae.getMessage());
    }
  }

  private void alterTableProperty(TCredentials c, String tableName, String property, String value,
      TableOperation op)
      throws ThriftSecurityException, ThriftTableOperationException, ThriftPropertyException {
    final TableId tableId = ClientServiceHandler.checkTableId(context, tableName, op);
    NamespaceId namespaceId = getNamespaceIdFromTableId(context, op, tableId);
    if (!security.canAlterTable(c, tableId, namespaceId)) {
      throw new ThriftSecurityException(c.getPrincipal(), SecurityErrorCode.PERMISSION_DENIED);
    }

    try {
      if (op == TableOperation.REMOVE_PROPERTY) {
        PropUtil.removeProperties(context, TablePropKey.of(tableId), List.of(property));
      } else if (op == TableOperation.SET_PROPERTY) {
        if (value == null || value.isEmpty()) {
          value = "";
        }
        checkIteratorPriorityConflicts("table:" + tableName + "tableId:" + tableId,
            Map.of(property, value), context.getTableConfiguration(tableId)
                .getAllPropertiesWithPrefix(Property.TABLE_ITERATOR_PREFIX));
        PropUtil.setProperties(context, TablePropKey.of(tableId), Map.of(property, value));
      } else {
        throw new UnsupportedOperationException("table operation:" + op.name());
      }
    } catch (IllegalStateException ex) {
      log.warn("Invalid table property, tried to {}: tableId: {} to: {}={}", op.name(),
          tableId.canonical(), property, value, ex);
      // race condition... table no longer exists? This call will throw an exception if the table
      // was deleted:
      ClientServiceHandler.checkTableId(context, tableName, op);
      throw new ThriftTableOperationException(tableId.canonical(), tableName, op,
          TableOperationExceptionType.OTHER, "Invalid table property, tried to set: tableId: "
              + tableId.canonical() + " to: " + property + "=" + value);
    } catch (IllegalArgumentException iae) {
      throw new ThriftPropertyException(property, value, iae.getMessage());
    }
  }

  private final Set<KeyExtent> hostingRequestInProgress = new ConcurrentSkipListSet<>();

  public void hostOndemand(Collection<KeyExtent> extents) {
    // This is only expected to be called for the user level
    Preconditions.checkState(
        extents.stream().allMatch(e -> Ample.DataLevel.of(e.tableId()) == Ample.DataLevel.USER));

    final List<KeyExtent> inProgress = new ArrayList<>();
    extents.forEach(ke -> {
      if (hostingRequestInProgress.add(ke)) {
        log.trace("Tablet hosting requested for: {} ", ke);
        inProgress.add(ke);
      } else {
        log.trace("Ignoring hosting request because another thread is currently processing it {}",
            ke);
      }
    });
    // Do not add any code here, it may interfere with the finally block removing extents from
    // hostingRequestInProgress
    try (var mutator = context.getAmple().conditionallyMutateTablets()) {
      inProgress.forEach(ke -> mutator.mutateTablet(ke).requireAbsentOperation()
          .requireTabletAvailability(TabletAvailability.ONDEMAND).requireAbsentLocation()
          .setHostingRequested()
          .submit(TabletMetadata::getHostingRequested, () -> "host ondemand"));

      List<KeyExtent> accepted = new ArrayList<>();

      mutator.process().forEach((extent, result) -> {
        if (result.getStatus() == Ample.ConditionalResult.Status.ACCEPTED) {
          accepted.add(extent);
        } else {
          if (log.isTraceEnabled()) {
            // only read the metadata if the logging is enabled
            log.trace("Failed to set hosting request {}", result.readMetadata());
          }
        }
      });

      events.event(accepted, "Initiated hosting for %d tablets", accepted.size());
    } finally {
      inProgress.forEach(hostingRequestInProgress::remove);
    }
  }

  @Override
  public void requestTabletHosting(TInfo tinfo, TCredentials credentials, String tableIdStr,
      List<TKeyExtent> extents) throws ThriftSecurityException, ThriftTableOperationException {

    final TableId tableId = TableId.of(tableIdStr);
    NamespaceId namespaceId = getNamespaceIdFromTableId(context, null, tableId);
    if (!security.canScan(credentials, tableId, namespaceId)) {
      throw new ThriftSecurityException(credentials.getPrincipal(),
          SecurityErrorCode.PERMISSION_DENIED);
    }

    mustBeOnline(context, tableId);

    hostOndemand(Lists.transform(extents, KeyExtent::fromThrift));
  }

  @Override
  public List<TKeyExtent> updateTabletMergeability(TInfo tinfo, TCredentials credentials,
      String tableName, Map<TKeyExtent,TTabletMergeability> splits)
      throws ThriftTableOperationException, ThriftSecurityException {

    final TableId tableId = ManagerClientServiceHandler.getTableId(context, tableName);
    NamespaceId namespaceId = getNamespaceIdFromTableId(context, null, tableId);

    if (!security.canSplitTablet(credentials, tableId, namespaceId)) {
      throw new ThriftSecurityException(credentials.getPrincipal(),
          SecurityErrorCode.PERMISSION_DENIED);
    }

    try (var tabletsMutator = context.getAmple().conditionallyMutateTablets()) {
      var currentTime = SteadyTime.from(context.instanceOperations().getManagerTime());
      for (Map.Entry<TKeyExtent,TTabletMergeability> split : splits.entrySet()) {
        var extent = KeyExtent.fromThrift(split.getKey());
        var tabletMergeability = TabletMergeabilityUtil.fromThrift(split.getValue());

        // Update the TabletMergeabilty metadata with the current manager time as
        // long as there is no existing operation set
        var updatedTm = TabletMergeabilityMetadata.toMetadata(tabletMergeability, currentTime);
        tabletsMutator.mutateTablet(extent).requireAbsentOperation()
            .putTabletMergeability(updatedTm)
            .submit(tm -> updatedTm.equals(tm.getTabletMergeability()),
                () -> "update TabletMergeability for " + extent + " to " + updatedTm);
      }

      var results = tabletsMutator.process();
      List<TKeyExtent> updated = new ArrayList<>(results.size());
      results.forEach((key, result) -> {
        if (result.getStatus() == Ample.ConditionalResult.Status.ACCEPTED) {
          updated.add(result.getExtent().toThrift());
        } else {
          log.debug("Unable to update TableMergeabilty: {}", result.getExtent());
        }
      });
      return updated;
    } catch (AccumuloException | AccumuloSecurityException e) {
      throw new IllegalStateException(e);
    }
  }
}
