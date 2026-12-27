package io.github.aspen_ddp.lucene.elasticsearch

import org.apache.logging.log4j.LogManager
import org.elasticsearch.cluster.{ClusterName, ClusterState}
import org.elasticsearch.cluster.metadata.AutoExpandReplicas
import org.elasticsearch.cluster.node.{DiscoveryNode, DiscoveryNodeRole}
import org.elasticsearch.common.settings.{Setting, Settings}
import org.elasticsearch.gateway.{MetadataStateFormat, PersistedClusterStateService}
import org.elasticsearch.xcontent.{NamedXContentRegistry, XContentBuilder, XContentParser}

import java.nio.file.Path

/** What keeps clusters that hold their state in Aspen (`aspen.cluster_state.enabled`, "the mode") apart from those that
  * do not, and nodes that cannot work in the mode out of it. Each refusal names the setting that is wrong and says what
  * to do, and changes nothing. See "Cluster state in Aspen" in docs/Design.md
  */
private[elasticsearch] object AspenClusterStateGuards:
  import AspenNodeSettings.{ClientConfig, ClusterStateEnabled, ContentAllocator, MetadataAllocator}

  /** The node attribute that tells the other nodes that a node is in the mode */
  val Attribute = "aspen_cluster_state"

  private val AttributeKey = s"node.attr.$Attribute"

  private def enabled(settings: Settings): Boolean = ClusterStateEnabled.get(settings)

  /** The settings that publish the mode as `Attribute`: none without it. Fails if the attribute is set by hand, as it
    * would win over the published one and could disagree with the setting
    */
  def attribute(settings: Settings): Settings =
    if settings.hasValue(AttributeKey) then
      throw new IllegalArgumentException(
        s"$AttributeKey must not be set: set ${ClusterStateEnabled.getKey}, which publishes it")
    if enabled(settings) then
      Settings.builder().put(AttributeKey, true).build()
    else
      Settings.EMPTY

  /** Fails if a node in the mode has settings it cannot work with. `settings` are the node's final ones */
  def checkSettings(settings: Settings): Unit =
    if enabled(settings) then
      def refuse(what: String): Nothing =
        throw new IllegalArgumentException(s"${ClusterStateEnabled.getKey} is true, $what")
      def require(setting: Setting[String], value: String): Unit =
        if setting.get(settings).isEmpty then
          refuse(s"so ${setting.getKey} is required on every node, whatever its roles: set it to $value")
      require(ClientConfig, "the path of an Aspen client config file under the node's config directory")
      for allocator <- List(MetadataAllocator, ContentAllocator) do
        require(allocator, "pool:<uuid> or group:<uuid>, the same on every node")
      if DiscoveryNode.getRolesFromSettings(settings).contains(DiscoveryNodeRole.VOTING_ONLY_NODE_ROLE) then
        refuse("which has no votes, so a voting_only node has no use, and could be elected: remove voting_only from " +
          "node.roles")
      val autoExpand = AutoExpandReplicas.SYSTEM_INDICES_SETTING
      if autoExpand.exists(settings) then
        refuse(s"but ${autoExpand.getKey} is set, and Aspen indices cannot expand their replicas automatically: " +
          "remove it")

  /** Fails if the node's data paths are of the other kind of cluster, or, in the mode, of a cluster of another name. To
    * go on would start a new, empty cluster, as each kind of node looks for its cluster's state in one place only, and
    * in the mode by the cluster's name
    */
  def checkDataPaths(settings: Settings, dataPaths: Array[Path]): Unit =
    def paths = dataPaths.mkString(", ")
    if enabled(settings) then
      if PersistedClusterStateService.nodeMetadata(dataPaths*) != null then
        throw new IllegalStateException(s"${ClusterStateEnabled.getKey} is true, but this node's data path ($paths) " +
          "holds a cluster state of its own: the node ran without the setting, and a cluster cannot be moved to it. " +
          s"Set ${ClusterStateEnabled.getKey} to false to go on with that cluster, or, to join or create one " +
          "that keeps its state in Aspen, start the node with an empty data path and also either another " +
          "cluster.name, or discovery.seed_hosts that name no node of the old cluster")
      val name = ClusterName.CLUSTER_NAME_SETTING.get(settings).value
      for path <- dataPaths; marked <- cluster(Array(path)) if marked != name do
        throw new IllegalStateException(s"cluster.name is $name, but this node, by its data path ($path), ran in the " +
          s"cluster $marked, whose state is in Aspen under that name. Set cluster.name to $marked to go on in it, or " +
          s"start the node with an empty data path to use it in the cluster $name, which is a new, empty one unless " +
          s"Aspen holds a state of that name. The state of $marked stays in Aspen either way")
    else
      cluster(dataPaths).foreach: name =>
        throw new IllegalStateException(s"${ClusterStateEnabled.getKey} is not true, but this node, by its data path " +
          s"($paths), ran in the cluster $name, which keeps its state in Aspen. Set ${ClusterStateEnabled.getKey} to " +
          "true to go on in it, or start the node with an empty data path to use it in another cluster")

  /** Marks the node's data paths, unless all of them are, as those of a node in the mode, in the cluster `clusterName`:
    * the only one that `checkDataPaths` lets a marked path name
    */
  def mark(dataPaths: Array[Path], clusterName: String): Unit =
    if dataPaths.exists(path => cluster(Array(path)).isEmpty) then
      Marker.writeAndCleanup(clusterName, dataPaths*): Unit

  private def cluster(dataPaths: Array[Path]): Option[String] =
    Option(Marker.loadLatestState(log, NamedXContentRegistry.EMPTY, dataPaths*))

  private def inMode(node: DiscoveryNode): Boolean =
    java.lang.Boolean.parseBoolean(node.getAttributes.get(Attribute))

  /** Whether two nodes can be in one cluster: both are in the mode, or neither is */
  def sameKind(a: DiscoveryNode, b: DiscoveryNode): Boolean = inMode(a) == inMode(b)

  /** Fails unless `node` and the master of `state` are both in the mode, or neither is. Elasticsearch asks this on the
    * master, of a node that joins it, and on the node, of the master's first state. Only the master counts: it decides
    * where the state is kept, and `state` may name another node that is still to be refused. A node without this plugin
    * counts as one without the mode
    */
  def checkJoin(node: DiscoveryNode, state: ClusterState): Unit =
    Option(state.nodes.getMasterNode).filterNot(sameKind(_, node)).foreach: master =>
      throw new IllegalStateException(s"node ${node.descriptionWithoutAttributes} cannot join the cluster of master " +
        s"${master.descriptionWithoutAttributes}: ${ClusterStateEnabled.getKey} is ${inMode(node)} on the node and " +
        s"${inMode(master)} on the master, and must be the same on every node of a cluster. Set it to " +
        s"${inMode(master)} on the node, and start it with an empty data path if it was in another cluster")

  private val log = LogManager.getLogger(getClass)

  /** The mark, a small file beside Elasticsearch's node metadata file, in the same format: the cluster's name */
  private object Marker extends MetadataStateFormat[String]("aspen-cluster-state-"):
    private val NameField = "cluster_name"

    override def toXContent(builder: XContentBuilder, clusterName: String): Unit =
      builder.field(NameField, clusterName)

    override def fromXContent(parser: XContentParser): String = parser.mapStrings().get(NameField)
