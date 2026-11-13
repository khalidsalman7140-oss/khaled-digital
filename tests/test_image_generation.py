import base64
import unittest

from image_generation import (
    ImageGenerationError,
    build_image_prompt,
    extract_generated_image,
)


class ImageGenerationTests(unittest.TestCase):
    def test_prompt_preserves_arabic_request_verbatim(self):
        request = "صمّم شعاراً مكتوباً عليه خالد الرقمية"
        self.assertIn(request, build_image_prompt(request))

    def test_extracts_real_image_content_from_interaction_steps(self):
        image = b"\x89PNG\r\n\x1a\nsmall-image-test"
        response = {
            "status": "completed",
            "steps": [
                {
                    "type": "model_output",
                    "content": [
                        {"type": "text", "text": "Generated."},
                        {
                            "type": "image",
                            "mime_type": "image/png",
                            "data": base64.b64encode(image).decode("ascii"),
                        },
                    ],
                }
            ],
        }
        actual, mime_type = extract_generated_image(response)
        self.assertEqual(actual, image)
        self.assertEqual(mime_type, "image/png")

    def test_does_not_treat_text_only_response_as_an_image(self):
        with self.assertRaises(ImageGenerationError) as raised:
            extract_generated_image(
                {"steps": [{"type": "model_output", "content": [{"type": "text", "text": "done"}]}]}
            )
        self.assertEqual(raised.exception.code, "no_image")


if __name__ == "__main__":
    unittest.main()
