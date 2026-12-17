package resources

import (
	"net/http"
	"reflect"

	apiv1alpha1 "xdts.io/mysql/proto/api/v1alpha1"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// Descriptor declares one resource's domain name, public kind and action support.
type Descriptor struct {
	DomainResource, Kind, Singular string
	Create, Update, Delete, Status bool
}

type entry struct {
	Descriptor
	name                               string
	domainType, documentType, listType reflect.Type
}

// Catalog is immutable after construction and stores no request or state values.
type Catalog struct {
	entries []entry
	byName  map[string]entry
}

// Describe returns a copy of a resource's capabilities.
func (c *Catalog) Describe(resource string) (Descriptor, bool) {
	entry, ok := c.byName[resource]
	return entry.Descriptor, ok
}

// Discovery returns only the three supported group and resource discoveries.
func (c *Catalog) Discovery(action string) *runtimev1alpha1.Response {
	version := &metav1.GroupVersionForDiscovery{GroupVersion: apiv1alpha1.APIVersion, Version: apiv1alpha1.Version}
	group := &metav1.APIGroup{ApiVersion: "v1", Kind: "APIGroup", Name: apiv1alpha1.GroupName, Versions: []*metav1.GroupVersionForDiscovery{version}, PreferredVersion: version}
	switch action {
	case "groups":
		return Success(http.StatusOK, &metav1.APIGroupList{ApiVersion: "v1", Kind: "APIGroupList", Groups: []*metav1.APIGroup{group}})
	case "group":
		return Success(http.StatusOK, group)
	case "resources":
		resources := make([]*metav1.APIResource, 0, len(c.entries))
		for _, entry := range c.entries {
			actions := []string{"list", "get"}
			if entry.Create {
				actions = append(actions, "create")
			}
			if entry.Update {
				actions = append(actions, "update")
			}
			if entry.Delete {
				actions = append(actions, "delete")
			}
			if entry.Status {
				actions = append(actions, "status")
			}
			if entry.name == "nodes" {
				actions = append(actions, "commands", "deployment", "reset-credentials", "force-delete")
			}
			if entry.name == "channels" {
				actions = append(actions, "state")
			}
			if entry.name == "consistency-checks" {
				actions = append(actions, "run", "repair")
			}
			resources = append(resources, &metav1.APIResource{Name: entry.name, SingularName: entry.Singular, Kind: entry.Kind, Verbs: []string{"post"}, Actions: actions})
		}
		return Success(http.StatusOK, &metav1.APIResourceList{ApiVersion: "v1", Kind: "APIResourceList", GroupVersion: apiv1alpha1.APIVersion, Resources: resources})
	default:
		return Failure(http.StatusNotFound, "discovery action not found")
	}
}

func register[D, A, L any](name string, descriptor Descriptor) entry {
	return entry{Descriptor: descriptor, name: name, domainType: reflect.TypeFor[D](), documentType: reflect.TypeFor[A]().Elem(), listType: reflect.TypeFor[L]().Elem()}
}

// NewCatalog defines every resource's type and capabilities in one place.
func NewCatalog() *Catalog {
	entries := []entry{
		register[*corev1alpha1.Script, *apiv1alpha1.Script, *apiv1alpha1.ScriptList]("scripts", Descriptor{"scripts", "Script", "script", true, true, true, false}),
		register[*corev1alpha1.Node, *apiv1alpha1.Node, *apiv1alpha1.NodeList]("nodes", Descriptor{"nodes", "Node", "node", true, true, true, true}),
		register[*corev1alpha1.DataSource, *apiv1alpha1.DataSource, *apiv1alpha1.DataSourceList]("datasources", Descriptor{"sources", "DataSource", "datasource", true, true, true, false}),
		register[*corev1alpha1.Channel, *apiv1alpha1.Channel, *apiv1alpha1.ChannelList]("channels", Descriptor{"channels", "Channel", "channel", true, true, true, false}),
		register[*corev1alpha1.Pipeline, *apiv1alpha1.Pipeline, *apiv1alpha1.PipelineList]("pipelines", Descriptor{"pipelines", "Pipeline", "pipeline", true, true, true, true}),
		register[*corev1alpha1.Mapping, *apiv1alpha1.Mapping, *apiv1alpha1.MappingList]("mappings", Descriptor{"mappings", "Mapping", "mapping", true, true, true, false}),
		register[*corev1alpha1.AccessRole, *apiv1alpha1.AccessRole, *apiv1alpha1.AccessRoleList]("roles", Descriptor{"roles", "AccessRole", "role", true, true, true, false}),
		register[*corev1alpha1.User, *apiv1alpha1.User, *apiv1alpha1.UserList]("users", Descriptor{"users", "User", "user", true, true, true, false}),
		register[*corev1alpha1.AlarmRule, *apiv1alpha1.AlarmRule, *apiv1alpha1.AlarmRuleList]("alarm-rules", Descriptor{"alarm-rules", "AlarmRule", "alarmrule", true, true, true, false}),
		register[*corev1alpha1.ConsistencyCheck, *apiv1alpha1.ConsistencyCheck, *apiv1alpha1.ConsistencyCheckList]("consistency-checks", Descriptor{"consistency-checks", "ConsistencyCheck", "consistencycheck", true, true, true, false}),
		register[*corev1alpha1.NotificationReceiver, *apiv1alpha1.NotificationReceiver, *apiv1alpha1.NotificationReceiverList]("notification-receivers", Descriptor{"notification-receivers", "NotificationReceiver", "notificationreceiver", true, true, true, false}),
		register[*runtimev1alpha1.Command, *apiv1alpha1.Command, *apiv1alpha1.CommandList]("commands", Descriptor{"commands", "Command", "command", true, false, false, true}),
	}
	catalog := &Catalog{entries: entries, byName: make(map[string]entry, len(entries))}
	for _, entry := range entries {
		catalog.byName[entry.name] = entry
	}
	return catalog
}
