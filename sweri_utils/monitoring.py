import logging
import re
import requests


logger = logging.getLogger(__name__)
TIMEOUT = 15


def _json(url, params=None, headers=None):
    response = requests.get(url, params={'f': 'json', **(params or {})},
                            headers=headers, timeout=TIMEOUT, allow_redirects=False)
    response.raise_for_status()
    if response.status_code != 200:
        raise ValueError('unexpected ArcGIS response status')
    data = response.json()
    if not isinstance(data, dict) or 'error' in data:
        raise ValueError('invalid or error response from ArcGIS')
    return data


def _layers(layers, in_boundaries=False, boundary_group='Administrative Boundaries'):
    for layer in layers:
        boundary = in_boundaries or layer.get('title', '').casefold() == boundary_group.casefold()
        if 'layers' in layer:
            yield from _layers(layer['layers'], boundary, boundary_group)
        else:
            yield layer, boundary


def _service_url(url):
    return re.sub(r'/\d+/?$', '', url.split('?')[0]).rstrip('/').casefold()


def monitor_services(portal_url, webmap_id, sources_url, boundary_group='Administrative Boundaries', portal_token=None):
    issues = []
    checked = {}

    def issue(message):
        issues.append(message)
        logger.warning('Supporting services: %s', message)

    def service(url, name, id_field=None):
        if not url:
            issue(f'{name}: missing service URL')
            return
        if url not in checked:
            try:
                metadata = _json(url)
                if re.search(r'/(?:FeatureServer|MapServer)/\d+/?$', url, re.I):
                    result = _json(url.rstrip('/') + '/query', {'where': '1=1', 'returnCountOnly': 'true'})
                    if 'count' not in result:
                        raise ValueError('missing query count')
                checked[url] = metadata
            except Exception:
                logger.exception('Supporting service check failed for %s', name)
                checked[url] = None
        metadata = checked[url]
        if metadata is None:
            issue(f'{name}: service unavailable or query failed')
        elif id_field is not None:
            fields = metadata.get('fields')
            if not id_field or not isinstance(fields, list) or not any(
                field.get('name', '').casefold() == id_field.casefold() for field in fields
            ):
                issue(f'{name}: intersection ID field {id_field or "(missing)"} not found')

    if not portal_url or not webmap_id:
        issue('Webmap monitoring is not configured (ESRI_PORTAL_URL and WEBMAP_ITEM_ID required)')
    else:
        portal = portal_url.rstrip('/') + '/sharing/rest/content/items/'
        headers = {'X-Esri-Authorization': 'Bearer ' + portal_token} if portal_token else None
        try:
            if not re.fullmatch(r'[\w-]+', webmap_id):
                raise ValueError('invalid webmap item ID')
            webmap = _json(portal + webmap_id + '/data', headers=headers)
            if not isinstance(webmap.get('operationalLayers'), list):
                raise ValueError('webmap has no operationalLayers')
            layers = list(_layers(webmap['operationalLayers'], boundary_group=boundary_group))
            if not any(boundary for _, boundary in layers):
                issue(f'Webmap: boundary group "{boundary_group}" not found or empty')
            for layer, boundary in layers:
                name = layer.get('title') or layer.get('id') or 'Unnamed webmap layer'
                url = layer.get('url')
                if boundary:
                    item_id = layer.get('itemId')
                    if not item_id:
                        issue(f'{name}: boundary layer is not registered as a portal item')
                    else:
                        try:
                            if not re.fullmatch(r'[\w-]+', item_id):
                                raise ValueError('invalid portal item ID')
                            item = _json(portal + item_id, headers=headers)
                            item_url = item.get('url')
                            if not url or not item_url or _service_url(url) != _service_url(item_url):
                                issue(f'{name}: webmap layer URL does not match its portal item')
                        except Exception:
                            logger.exception('Portal item check failed for %s', name)
                            issue(f'{name}: portal item unavailable')
                if url:
                    service(url, name)
                elif boundary:
                    issue(f'{name}: missing service URL')
        except Exception:
            logger.exception('Webmap check failed')
            issue('Webmap unavailable or invalid')

    if not sources_url:
        issue('Intersection source monitoring is not configured (INTERSECTION_SOURCES_VIEW_URL required)')
    else:
        try:
            offset = 0
            while True:
                page = _json(sources_url.rstrip('/') + '/0/query', {
                    'where': '1=1', 'outFields': '*', 'returnGeometry': 'false',
                    'resultOffset': offset, 'resultRecordCount': 1000,
                })
                features = page.get('features')
                if not isinstance(features, list):
                    raise ValueError('missing intersection source features')
                for feature in features:
                    source = feature['attributes']
                    if source.get('source_type') == 'url':
                        service(source.get('source'), source.get('name') or source.get('id_source') or 'Intersection source',
                                source.get('uid_fields') or '')
                if not page.get('exceededTransferLimit'):
                    break
                if not features:
                    raise ValueError('empty intersection source page')
                offset += len(features)
        except Exception:
            logger.exception('Intersection source registry check failed')
            issue('Intersection source registry unavailable or invalid')

    return issues
