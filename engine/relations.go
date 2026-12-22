package kubernetes

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/metadata"
)

// Relations uses metadata-only requests: Secret contents and large specifications
// never cross the bridge just to construct an ownership tree. Discovery includes CRDs.
func (s *Session) relations(ctx context.Context, r request) (interface{}, error) {
	if r.UID == "" {
		return nil, errors.New("Refresh the resource before inspecting ownership")
	}
	client, err := metadata.NewForConfigAndClient(s.configSnapshot(), s.httpClient)
	if err != nil {
		return nil, err
	}
	owner, err := client.Resource(r.gvr()).Namespace(r.Namespace).Get(ctx, r.Name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	if string(owner.UID) != r.UID {
		return nil, errors.New("Resource was replaced; refresh before inspecting ownership")
	}
	discovery, err := s.scopedDiscovery(ctx)
	if err != nil {
		return nil, err
	}
	lists, discoveryErr := discovery.ServerPreferredResources()
	if len(lists) == 0 && discoveryErr != nil {
		return nil, discoveryErr
	}
	warnings := []string{}
	if discoveryErr != nil {
		warnings = append(warnings, "Some API groups were unavailable during discovery")
	}
	items := []map[string]interface{}{}
	scanned := 0
	for _, list := range lists {
		gv, err := schema.ParseGroupVersion(list.GroupVersion)
		if err != nil {
			continue
		}
		for _, api := range list.APIResources {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if strings.Contains(api.Name, "/") || (!api.Namespaced && r.Namespace != "") {
				continue
			}
			canList := false
			for _, verb := range api.Verbs {
				if verb == "list" {
					canList = true
				}
			}
			if !canList {
				continue
			}
			gvr := gv.WithResource(api.Name)
			cursor := ""
			count := 0
			for {
				batch, err := client.Resource(gvr).Namespace(r.Namespace).List(ctx, metav1.ListOptions{Limit: 200, Continue: cursor})
				if err != nil {
					warnings = append(warnings, fmt.Sprintf("%s: %s", gvr.GroupResource(), err))
					break
				}
				scanned += len(batch.Items)
				count += len(batch.Items)
				for _, object := range batch.Items {
					for _, owner := range object.OwnerReferences {
						if string(owner.UID) == r.UID {
							items = append(items, map[string]interface{}{"group": gv.Group, "version": gv.Version, "resource": api.Name, "kind": api.Kind, "namespace": object.Namespace, "name": object.Name, "uid": object.UID})
							break
						}
					}
				}
				cursor = batch.Continue
				if cursor == "" {
					break
				}
				if count >= 2000 || scanned >= 10000 {
					warnings = append(warnings, api.Name+": scan limit reached; list this resource type to inspect additional objects")
					break
				}
			}
			if scanned >= 10000 {
				warnings = append(warnings, "Cluster scan limit reached; results may be incomplete")
				break
			}
		}
		if scanned >= 10000 {
			break
		}
	}
	sort.Slice(items, func(i, j int) bool {
		return fmt.Sprint(items[i]["kind"], items[i]["name"]) < fmt.Sprint(items[j]["kind"], items[j]["name"])
	})
	return map[string]interface{}{"items": items, "warnings": warnings}, nil
}
