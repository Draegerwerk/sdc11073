"""Factory functions that create the hosted services of a provider."""

from __future__ import annotations

import typing
from dataclasses import dataclass
from typing import TYPE_CHECKING

from sdc11073.provider.dpwshostedservice import DPWSHostedService

if TYPE_CHECKING:
    from collections.abc import Mapping

    from sdc11073.provider import (
        ContainmentTreeService,
        ContextService,
        DescriptionEventService,
        GetService,
        LocalizationService,
        SetService,
        StateEventService,
        WaveformService,
    )
    from sdc11073.provider.porttypes.porttypebase import DPWSPortTypeBase
    from sdc11073.provider.providerimpl import SdcProvider, SdcProviderComponents
    from sdc11073.provider.subscriptionmgr_base import SubscriptionManagerProtocol

    __SERVICES_BY_NAME__ = dict[
        str,
        DPWSPortTypeBase
        | GetService
        | SetService
        | ContextService
        | DescriptionEventService
        | StateEventService
        | WaveformService
        | ContainmentTreeService
        | LocalizationService,
    ]


@dataclass(frozen=True)
class HostedServices:
    """Container for all instantiated hosted services and port types.

    The references to the services are for convenience.
    """

    dpws_hosted_services: Mapping[str, DPWSHostedService]
    get_service: GetService
    set_service: SetService | None = None
    context_service: ContextService | None = None
    description_event_service: DescriptionEventService | None = None
    state_event_service: StateEventService | None = None
    waveform_service: WaveformService | None = None
    containment_tree_service: ContainmentTreeService | None = None
    localization_service: LocalizationService | None = None


def mk_dpws_hosts(
    sdc_device: SdcProvider,
    components: SdcProviderComponents,
    dpws_hosted_service_cls: type[DPWSHostedService],
    subscription_managers: Mapping[str, SubscriptionManagerProtocol],
) -> tuple[dict[str, DPWSHostedService], __SERVICES_BY_NAME__]:
    """Instantiate the DPWS hosted services defined by the components.

    :param sdc_device: the provider the services belong to
    :param components: the components definition listing the hosted services
    :param dpws_hosted_service_cls: the class used to instantiate each hosted service
    :param subscription_managers: subscription managers by host name
    :return: a tuple of (hosted services by host name, port type services by name)
    """
    dpws_services: dict[str, DPWSHostedService] = {}
    services_by_name: __SERVICES_BY_NAME__ = {}
    for host_name, service_cls_list in components.hosted_services.items():
        services = []
        for service_cls in service_cls_list:
            service = service_cls(sdc_device)
            services.append(service)
            if service.port_type_name is None:
                msg = f'Service {service.__class__.__name__} has no port_type_name specified.'
                raise ValueError(msg)
            services_by_name[service.port_type_name.localname] = service
        subscription_manager = subscription_managers.get(host_name)
        dpws_services[host_name] = dpws_hosted_service_cls(sdc_device, subscription_manager, host_name, services)
    return dpws_services, services_by_name


def mk_all_services(
    sdc_device: SdcProvider,
    components: SdcProviderComponents,
    subscription_managers: Mapping[str, SubscriptionManagerProtocol],
) -> HostedServices:
    """Instantiate all hosted services of the provider.

    :param sdc_device: the provider the services belong to
    :param components: the components definition listing the hosted services
    :param subscription_managers: subscription managers by host name
    :return: a HostedServices instance referencing all created services
    """
    # register all services with their endpoint references acc. to structure in components
    dpws_hosts, services_by_name = mk_dpws_hosts(sdc_device, components, DPWSHostedService, subscription_managers)
    if 'GetService' not in services_by_name:
        raise RuntimeError('GetService not found')
    get_service = typing.cast('GetService', services_by_name['GetService'])
    set_service = (
        typing.cast('SetService', services_by_name['SetService']) if services_by_name.get('SetService') else None
    )
    context_service = (
        typing.cast('ContextService', services_by_name['ContextService'])
        if services_by_name.get('ContextService')
        else None
    )
    description_event_service = (
        typing.cast('DescriptionEventService', services_by_name['DescriptionEventService'])
        if services_by_name.get('DescriptionEventService')
        else None
    )
    state_event_service = (
        typing.cast('StateEventService', services_by_name['StateEventService'])
        if services_by_name.get('StateEventService')
        else None
    )

    waveform_service = (
        typing.cast('WaveformService', services_by_name['WaveformService'])
        if services_by_name.get('WaveformService')
        else None
    )

    containment_tree_service = (
        typing.cast('ContainmentTreeService', services_by_name['ContainmentTreeService'])
        if services_by_name.get('ContainmentTreeService')
        else None
    )

    localization_service = (
        typing.cast('LocalizationService', services_by_name['LocalizationService'])
        if services_by_name.get('LocalizationService')
        else None
    )

    return HostedServices(
        dpws_hosted_services=dpws_hosts,
        get_service=get_service,
        set_service=set_service,
        context_service=context_service,
        description_event_service=description_event_service,
        state_event_service=state_event_service,
        waveform_service=waveform_service,
        containment_tree_service=containment_tree_service,
        localization_service=localization_service,
    )
