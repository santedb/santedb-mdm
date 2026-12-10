using DocumentFormat.OpenXml.Wordprocessing;
using Hl7.Fhir.Model;
using Hl7.Fhir.Rest;
using RestSrvr;
using SanteDB.Core.i18n;
using SanteDB.Core.Model;
using SanteDB.Core.Model.Interfaces;
using SanteDB.Messaging.FHIR;
using SanteDB.Messaging.FHIR.Extensions;
using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Text;

namespace SanteDB.Persistence.MDM.Rest.FHIR
{
    /// <summary>
    /// FHIR MDM Record of truth - promotes or sets the ROT
    /// </summary>
    [System.ComponentModel.DisplayName("MDM Record Of Truth Status")]
    [System.ComponentModel.Description("When true, indicates that the record is a ROT record. If submitted from a client, will instruct the MDM that the data is a ROT record.")]
    public class FhirMdmRecordOfTruthExtension : IFhirExtensionHandlerEx
    {
        /// <inheritdoc/>
        public FHIRAllTypes ValueType => FHIRAllTypes.Boolean;

        /// <inheritdoc/>
        public bool IsModifier => true;

        /// <inheritdoc/>
        public Uri Uri => new Uri($"{FhirConstants.SanteDBProfile}/extension/Patient/record-of-truth");

        /// <inheritdoc/>
        public Uri ProfileUri => new Uri(FhirConstants.SanteDBProfile);

        /// <inheritdoc/>
        public ResourceType? AppliesTo => ResourceType.Patient;

        /// <inheritdoc/>
        public IEnumerable<Extension> Construct(IAnnotatedResource modelObject)
        {
            if(modelObject is Core.Model.Roles.Patient pat)
            {
                yield return new Extension(this.Uri.ToString(), new FhirBoolean(pat.GetTag(MdmConstants.MdmRotIndicatorTag) == "true"));
            }
        }

        /// <inheritdoc/>
        public bool Parse(Extension fhirExtension, IdentifiedData modelObject)
        {
            if(modelObject is Core.Model.Roles.Patient pat && 
                fhirExtension.Value is FhirBoolean fb)
            {
                if(!RestOperationContext.Current.IncomingRequest.HttpMethod.Equals("PUT", StringComparison.InvariantCultureIgnoreCase))
                {
                    throw new ArgumentException(String.Format(ErrorMessages.INVALID_CONTEXT));
                }
                var isCurrentlyRot = pat.GetTag(MdmConstants.MdmRotIndicatorTag) == "true";
                if(fb.Value.GetValueOrDefault() && !isCurrentlyRot) // We are not a ROT, but the user is asking for it
                {
                    pat.DeterminerConceptKey = MdmConstants.RecordOfTruthDeterminer;
                    pat.AddTag(MdmConstants.MdmTypeTag, "T");
                }
                else if(!fb.Value.GetValueOrDefault() && isCurrentlyRot) // They are trying to remove the ROT flag - not allowed
                {
                    throw new InvalidOperationException(String.Format(ErrorMessages.WOULD_RESULT_INVALID_STATE, "unset of ROT flag"));
                }
            }
            return true;
        }
    }
}
