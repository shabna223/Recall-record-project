"""Shared pytest fixtures using actual NHTSA recallsByVehicle payload structure."""

import pytest


@pytest.fixture
def sample_nhtsa_payload():
    return {
        "Count": 2,
        "Message": "Results returned successfully",
        "results": [
            {
                "Manufacturer": "TURTLE TOP",
                "NHTSACampaignNumber": "12V044000",
                "parkIt": False,
                "parkOutSide": False,
                "overTheAirUpdate": False,
                "NHTSAActionNumber": "EQ11002",
                "ReportReceivedDate": "02/02/2012",
                "Component": "EQUIPMENT:APPLIANCE:AIR CONDITIONER",
                "Summary": "TURTLE TOP IS RECALLING CERTAIN MODEL 2008 THROUGH 2011 ODYSSEY.",
                "Consequence": "IF SUFFICIENT ARCING OCCURS, THE FUSE HOLDER MAY MELT.",
                "Remedy": "TURTLE TOP WILL NOTIFY OWNERS.",
                "Notes": "OWNERS MAY ALSO CONTACT NHTSA.",
                "ModelYear": "2009",
                "Make": "TURTLE TOP",
                "Model": "ODYSSEY XL",
            },
            {
                "Manufacturer": "TURTLE TOP",
                "NHTSACampaignNumber": "10V092000",
                "parkIt": False,
                "parkOutSide": False,
                "overTheAirUpdate": False,
                "ReportReceivedDate": "12/03/2010",
                "Component": "EQUIPMENT:APPLIANCE:AIR CONDITIONER",
                "Summary": "TURTLE TOP IS RECALLING CERTAIN MODEL YEAR 2009 ODYSSEY TRANSIT BUSES.",
                "Consequence": "OVERHEATING OF THE CONDENSER UNIT WIRES COULD RESULT IN A FIRE.",
                "Remedy": "TURTLE TOP WILL NOTIFY OWNERS.",
                "Notes": "OWNERS MAY ALSO CONTACT NHTSA.",
                "ModelYear": "2009",
                "Make": "TURTLE TOP",
                "Model": "ODYSSEY XL",
            },
        ],
    }
